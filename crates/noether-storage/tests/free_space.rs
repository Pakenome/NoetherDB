//! Questions about the free space that are slow, fail or panic.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, SimFile};
use noether_storage::{Db, Error, Namespace, Options};
use noether_wal::{Dir, LogFile};

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Longer than an answer about the free space is reused.
const NOTICE: Duration = Duration::from_millis(600);

#[derive(Clone, Copy, Default, PartialEq)]
enum Answer {
    #[default]
    Right,
    Fail,
    Panic,
}

/// One answer about the free space. The database asks for two each time it wants to know.
#[derive(Clone, Copy)]
struct Asked {
    is_second: bool,
    /// By the thread that only asks, and not by a write.
    in_background: bool,
    begin: Instant,
    end: Instant,
    /// How long the pause asked for with `delay` really took.
    pause: Duration,
}

/// How to answer in the thread of the database that asks, and in all others.
#[derive(Default)]
struct Plan {
    background: Mutex<Answer>,
    others: Mutex<Answer>,
    /// Milliseconds between looking at the disk and answering.
    delay: AtomicU64,
    /// The same, only for the second question of each pair in the background.
    late: AtomicU64,
    /// Milliseconds that a sync of the log takes.
    sync: AtomicU64,
    questions: AtomicUsize,
    /// Only to tell what happened.
    asked: Mutex<Vec<Asked>>,
    background_questions: AtomicUsize,
    /// Least free space seen after any write.
    lowest: AtomicU64,
    /// The same, only after the data file grew.
    lowest_growth: AtomicU64,
    /// Bytes of the next growth that are written before it finds the disk full.
    short_growth: Mutex<Option<usize>>,
}

#[derive(Clone, Default)]
struct Slow {
    disk: Disk,
    plan: Arc<Plan>,
}

struct SlowFile {
    owner: Slow,
    file: SimFile,
    is_data: bool,
}

impl Slow {
    fn wrap(&self, name: &str, file: SimFile) -> SlowFile {
        SlowFile {
            owner: self.clone(),
            file,
            is_data: name == "data",
        }
    }

    fn set(&self, background: Answer, others: Answer) {
        *self.plan.background.lock().unwrap() = background;
        *self.plan.others.lock().unwrap() = others;
    }

    /// Whether nothing of a database that used it is left, threads included.
    fn is_unused(&self) -> bool {
        Arc::strong_count(&self.plan) == 1
    }

    /// When each question began, and when its answer arrived. They come in order, because
    /// only one thread asks at a time.
    fn questions(&self) -> Vec<(Instant, Instant)> {
        self.questions_of(|_| true)
    }

    fn questions_of(&self, is_wanted: impl Fn(&Asked) -> bool) -> Vec<(Instant, Instant)> {
        let mut first = None;
        let mut questions = Vec::new();
        let asked = self.plan.asked.lock().unwrap();
        for asked in asked.iter().filter(|asked| is_wanted(asked)) {
            if !asked.is_second {
                first = Some(asked.begin);
            } else if let Some(begin) = first.take() {
                questions.push((begin, asked.end));
            }
        }
        questions
    }

    /// Prints how long the pauses really took, and the greatest age that an answer
    /// reached before the next one arrived.
    fn print_pauses(&self) {
        let asked = self.plan.asked.lock().unwrap();
        let mut pauses: Vec<_> = asked.iter().map(|a| a.pause).collect();
        drop(asked);
        pauses.sort_unstable();
        let questions = self.questions();
        let oldest = questions.windows(2).map(|pair| pair[1].1 - pair[0].0).max();
        println!(
            "  {} pauses of {} ms: p50 {:.1?}, max {:.1?}; oldest answer {:.1?}",
            pauses.len(),
            self.plan.delay.load(Relaxed),
            pauses.get(pauses.len() / 2).unwrap_or(&Duration::ZERO),
            pauses.last().unwrap_or(&Duration::ZERO),
            oldest.unwrap_or_default(),
        );
    }

    /// Prints the writes that waited, and returns how many had no reason to.
    ///
    /// An answer lasts 500 ms, and a write is slow from 45 ms on. So a write that began with
    /// a younger answer than 455 ms had no reason to wait for a question. If it ended
    /// together with one, it did. Otherwise it waited for something else, which can happen
    /// during a question by chance, as one is in progress about half of the time.
    ///
    /// With an older answer it had to ask, which is only right if the next question began in
    /// time, about 100 ms after the last one ended. Then the pauses made the answer old.
    fn wrong_waits(&self, mut waits: Vec<(Instant, Instant)>) -> usize {
        waits.sort_unstable();
        let questions = self.questions();
        let mut wrong = 0;
        for (begin, end) in waits {
            let last = questions.iter().rposition(|question| question.1 <= begin);
            let age = last.map_or(Duration::ZERO, |i| begin - questions[i].0);
            let next = last.and_then(|i| questions.get(i + 1));
            let next = next.map_or(end, |question| question.0);
            let interval = last.map_or(Duration::ZERO, |i| next - questions[i].1);
            let ended = questions.iter().rfind(|question| question.1 <= end);
            let after = ended.map_or(Duration::MAX, |question| end - question.1);
            let is_wrong = match age < Duration::from_millis(455) {
                true => after < Duration::from_millis(10),
                false => interval > LATE,
            };
            wrong += usize::from(is_wrong);
            println!(
                "  waited {:.1?}, {:.1?} of it during questions; the answer was {age:.1?} old, \
                 the next question began {interval:.1?} after it; ended {after:.1?} after a \
                 question; wrong: {is_wrong}",
                end - begin,
                self.time_asking(begin, end),
            );
        }
        wrong
    }

    /// Usual time from the end of a question in the background to the beginning of the next
    /// one there. The writes also ask when the answers get old, which would hide that the
    /// background asks too seldom.
    fn interval(&self) -> Duration {
        let questions = self.questions_of(|asked| asked.in_background);
        let mut intervals: Vec<_> = questions.windows(2).map(|q| q[1].0 - q[0].1).collect();
        intervals.sort_unstable();
        let usual = intervals.get(intervals.len() / 2);
        // It asked once at most.
        usual.copied().unwrap_or(Duration::MAX)
    }

    /// How much of this time the database was waiting for an answer.
    fn time_asking(&self, begin: Instant, end: Instant) -> Duration {
        let asked = self.plan.asked.lock().unwrap();
        let both = |a: &Asked| a.end.min(end).saturating_duration_since(a.begin.max(begin));
        asked.iter().map(both).sum()
    }

    fn leave(&self, free: u64) {
        self.disk.set_free_space(Some(free));
        thread::sleep(NOTICE);
    }
}

impl Dir for Slow {
    type File = SlowFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<SlowFile> {
        Ok(self.wrap(name, self.disk.create(name)?))
    }

    fn open(&self, name: &str) -> io::Result<SlowFile> {
        Ok(self.wrap(name, self.disk.open(name)?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        let begin = Instant::now();
        let answer = self.disk.free_space();
        let plan = &self.plan;
        let is_second = plan.questions.fetch_add(1, Relaxed) % 2 == 1;
        let in_background = thread::current().name() == Some("noether-space");
        let how = if in_background {
            if plan.background_questions.fetch_add(1, Relaxed) % 2 == 1 {
                thread::sleep(Duration::from_millis(plan.late.load(Relaxed)));
            }
            *plan.background.lock().unwrap()
        } else {
            *plan.others.lock().unwrap()
        };
        let pause = Instant::now();
        thread::sleep(Duration::from_millis(plan.delay.load(Relaxed)));
        let asked = Asked {
            is_second,
            in_background,
            begin,
            end: Instant::now(),
            pause: pause.elapsed(),
        };
        plan.asked.lock().unwrap().push(asked);
        match how {
            Answer::Right => answer,
            Answer::Fail => Err(io::Error::other("injected failure")),
            Answer::Panic => panic!("injected panic"),
        }
    }
}

impl LogFile for SlowFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.file.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let plan = &self.owner.plan;
        let grows = self.is_data && offset + buf.len() as u64 > self.file.size()?;
        if grows && let Some(len) = plan.short_growth.lock().unwrap().take() {
            self.file.write_all_at(&buf[..len], offset)?;
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.file.write_all_at(buf, offset)?;
        let free = self.owner.disk.free_space()?;
        plan.lowest.fetch_min(free, Relaxed);
        if grows {
            plan.lowest_growth.fetch_min(free, Relaxed);
        }
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        self.file.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.file.set_size(size)
    }

    fn sync(&self) -> io::Result<()> {
        if !self.is_data {
            thread::sleep(Duration::from_millis(self.owner.plan.sync.load(Relaxed)));
        }
        self.file.sync()
    }
}

/// Held for writing by the tests that measure time, and for reading by the others. Together
/// they need more than three processors, and those would measure the wait for one.
static TURN: RwLock<()> = RwLock::new(());

fn alone() -> RwLockWriteGuard<'static, ()> {
    // A test that failed does not make the others fail.
    TURN.write().unwrap_or_else(PoisonError::into_inner)
}

fn together() -> RwLockReadGuard<'static, ()> {
    TURN.read().unwrap_or_else(PoisonError::into_inner)
}

fn open(dir: &Slow) -> Result<Db<Slow>, Error> {
    open_with_cache(dir, 8192)
}

fn open_with_cache(dir: &Slow, pages: usize) -> Result<Db<Slow>, Error> {
    let mut options = Options::default();
    options.cache_pages = pages;
    options.max_log_size = 256 * MIB;
    options.reserve = RESERVE;
    Db::open_in(dir.clone(), dir.clone(), options)
}

/// The database asks 100 ms after the last answer. This leaves as much again for the
/// computer.
const LATE: Duration = Duration::from_millis(200);

/// Fails a whole test instead of blocking forever.
fn within(seconds: u64, test: impl FnOnce() + Send + 'static) {
    let (sender, finished) = mpsc::channel();
    let thread = thread::spawn(move || {
        test();
        let _ = sender.send(());
    });
    match finished.recv_timeout(Duration::from_secs(seconds)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still running after {seconds} s"),
        _ => thread.join().unwrap(),
    }
}

/// Fails if `is_right` is false three times. The times when `is_busy` finds, right after,
/// that the computer is slow without the database being the reason, do not count.
fn check(what: &str, mut is_right: impl FnMut() -> bool, mut is_busy: impl FnMut() -> bool) {
    let start = Instant::now();
    let mut wrong = 0;
    while !is_right() {
        if is_busy() {
            let waited = start.elapsed();
            assert!(waited < Duration::from_secs(150), "never enough processor");
        } else {
            wrong += 1;
            assert!(wrong < 3, "{what}");
        }
    }
}

fn is_full(result: Result<(), Error>) -> bool {
    match result {
        Ok(()) => false,
        Err(Error::DiskFull) => true,
        Err(e) => panic!("{e}"),
    }
}

/// Writes end while the question is on its way, and the answer does not know them.
/// If one was forgotten, the log would use the half of the reserve that is not for
/// it.
#[test]
fn writes_that_end_during_a_question_are_counted() {
    let _together = together();
    // Takes most of a minute even alone.
    within(300, || {
        for delay in [0, 5, 20] {
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            // Free pages, so that only the log grows from here on.
            for t in 0..40u8 {
                space.put(&[t], &[1; 60_000]).unwrap();
            }
            for t in 0..20u8 {
                space.delete(&[t]).unwrap();
            }
            db.checkpoint().unwrap();
            dir.plan.delay.store(delay, Relaxed);
            let refused = AtomicUsize::new(0);
            for extra in [3, 12, 30] {
                dir.leave(RESERVE / 2 + extra * MIB);
                dir.plan.lowest.store(u64::MAX, Relaxed);
                thread::scope(|scope| {
                    for t in 20..36u8 {
                        let (space, refused) = (&space, &refused);
                        scope.spawn(move || {
                            for i in 0..40 {
                                let full = is_full(space.put(&[t], &[i; 60_000]));
                                refused.fetch_add(usize::from(full), Relaxed);
                            }
                        });
                    }
                });
                let lowest = dir.plan.lowest.load(Relaxed);
                println!(
                    "delay {delay}, extra {extra}: lowest {} KiB from the limit, refused {}",
                    (lowest as i64 - (RESERVE / 2) as i64) / 1024,
                    refused.load(Relaxed)
                );
                assert!(lowest >= RESERVE / 2, "delay {delay}, extra {extra}");
            }
        }
    });
}

/// Each answer comes from before a group of writes that already ended when it
/// arrives. Forgetting them would allow as many again, several times in a row.
#[test]
fn an_answer_older_than_the_writes_does_not_bring_space_back() {
    let _together = together();
    let dir = Slow::default();
    let db = open(&dir).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for _ in 0..3 {
        space.put(b"k", &[1; 60_000]).unwrap();
    }
    db.checkpoint().unwrap();
    dir.leave(RESERVE / 2 + 6 * MIB);
    dir.plan.lowest.store(u64::MAX, Relaxed);
    dir.plan.late.store(200, Relaxed);
    let mut accepted = 0;
    for _ in 0..6 {
        // Until the system looked at both disks, but did not answer yet.
        let before = dir.plan.background_questions.load(Relaxed) / 2;
        while dir.plan.background_questions.load(Relaxed) / 2 == before {
            thread::sleep(Duration::from_millis(1));
        }
        for i in 0..30 {
            accepted += usize::from(!is_full(space.put(b"k", &[i; 60_000])));
        }
    }
    let lowest = dir.plan.lowest.load(Relaxed);
    let spare = (lowest as i64 - (RESERVE / 2) as i64) / KIB as i64;
    println!("accepted {accepted}, {spare} KiB above the limit");
    assert!(accepted > 40);
    assert!(spare >= 0, "{} KiB below the limit", -spare);
}

/// How many of the writes of four threads took long, while each pause takes `delay` ms, and
/// how many of these had no reason to.
fn slow_writes(dir: &Slow, space: &Namespace<'_, Slow>, delay: u64) -> (usize, usize) {
    dir.plan.asked.lock().unwrap().clear();
    dir.plan.delay.store(delay, Relaxed);
    thread::sleep(NOTICE);
    space.put(b"k", b"v").unwrap();
    let waits = Mutex::new(Vec::new());
    let (slow, total) = (AtomicUsize::new(0), AtomicUsize::new(0));
    thread::scope(|scope| {
        for t in 0..4u8 {
            let (slow, total, waits) = (&slow, &total, &waits);
            scope.spawn(move || {
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(2) {
                    let write = Instant::now();
                    // Some of them make the file grow.
                    space.put(&[t, 1], &[1; 20_000]).unwrap();
                    space.delete(&[t, 1]).unwrap();
                    let waited = write.elapsed() > Duration::from_millis(45);
                    if waited {
                        waits.lock().unwrap().push((write, Instant::now()));
                    }
                    slow.fetch_add(usize::from(waited), Relaxed);
                    total.fetch_add(1, Relaxed);
                    thread::sleep(Duration::from_millis(1));
                }
            });
        }
    });
    let (slow, total) = (slow.into_inner(), total.into_inner());
    println!("delay {delay}: {slow} of {total} waited");
    dir.print_pauses();
    (slow, dir.wrong_waits(waits.into_inner().unwrap()))
}

/// With space to spare, a write only waits for an answer if the last one is too old, and
/// only a slow system makes it so.
#[test]
fn writes_do_not_wait_for_a_slow_answer() {
    let _alone = alone();
    within(240, || {
        let dir = Slow::default();
        let db = open(&dir).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        dir.disk.set_free_space(Some(1024 * MIB));
        // On a slow computer, pauses of 50 ms can take so long that every answer is too old
        // when the next question begins, which excuses all waits. Shorter ones do not.
        for delay in [50, 25] {
            check(
                "writes waited for the answers",
                || slow_writes(&dir, &space, delay).1 <= 4,
                // Answers that come at once hold nobody back.
                || slow_writes(&dir, &space, 0).0 > 4,
            );
        }
        // Long pauses excuse the waits of a database that asks too seldom. So this looks at
        // how often it asks, with no pauses, whether or not the writes also had to ask.
        check(
            "the database asked too seldom",
            || {
                slow_writes(&dir, &space, 0);
                println!(
                    "  {:.1?} between questions in the background",
                    dir.interval()
                );
                dir.interval() < LATE
            },
            || false,
        );
        for delay in [90, 150, 300] {
            slow_writes(&dir, &space, delay);
        }
    });
}

/// Whatever happens to the thread that asks, writes notice a full disk, report
/// errors, and work again when the disk does. Closing works too.
#[test]
fn failures_to_ask_neither_block_nor_hide() {
    let _together = together();
    within(60, || {
        for background in [Answer::Right, Answer::Fail, Answer::Panic] {
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            dir.set(background, Answer::Right);
            thread::sleep(Duration::from_millis(250));
            space.put(b"k", b"1").unwrap();
            dir.leave(0);
            for _ in 0..20 {
                assert!(is_full(space.put(b"k", b"2")));
            }
            dir.leave(1024 * MIB);
            space.put(b"k", b"3").unwrap();

            for others in [Answer::Fail, Answer::Panic] {
                dir.set(background, others);
                if background == Answer::Right {
                    // The thread still answers, so nobody else has to.
                    space.put(b"k", b"4").unwrap();
                    dir.set(others, others);
                }
                thread::sleep(NOTICE);
                let result = catch_unwind(AssertUnwindSafe(|| space.put(b"k", b"5")));
                match others {
                    Answer::Fail => assert!(matches!(result, Ok(Err(Error::Io(_))))),
                    _ => assert!(result.is_err()),
                }
                assert!(space.get(b"k").unwrap().is_some());
                dir.set(background, Answer::Right);
                space.put(b"k", b"6").unwrap();
            }
            db.checkpoint().unwrap();
            db.verify_shared().unwrap();
            db.close().unwrap();
            assert!(dir.is_unused());
        }
    });
}

/// Time to close a database 200 times.
fn closing(dir: &Slow) -> Duration {
    let mut closing = Duration::ZERO;
    for i in 0..200 {
        // With the smallest cache, almost nothing else takes time.
        let db = open_with_cache(dir, 256).unwrap();
        // Until the thread waits for the next question.
        thread::sleep(Duration::from_millis(5));
        let start = Instant::now();
        if i % 2 == 0 {
            db.close().unwrap();
        } else {
            drop(db);
        }
        closing += start.elapsed();
        assert!(dir.is_unused(), "round {i}");
    }
    println!("closing took {closing:?}");
    closing
}

/// Time to wake up and end as many threads as [`closing`] does, without a database.
fn ending_threads() -> Duration {
    let mut ending = Duration::ZERO;
    for _ in 0..200 {
        let threads = [(); 4].map(|()| thread::spawn(thread::park));
        thread::sleep(Duration::from_millis(5));
        let start = Instant::now();
        for thread in threads {
            thread.thread().unpark();
            thread.join().unwrap();
        }
        ending += start.elapsed();
    }
    println!("ending threads took {ending:?}");
    ending
}

#[test]
fn no_thread_outlives_the_database() {
    let _alone = alone();
    within(240, || {
        let dir = Slow::default();
        // Otherwise most of the 200 would take the 100 ms between two questions.
        check(
            "closing waited for the next question",
            || closing(&dir) < Duration::from_secs(2),
            || ending_threads() > Duration::from_millis(500),
        );

        // During a question, and with a dead thread.
        for answer in [Answer::Right, Answer::Fail, Answer::Panic] {
            let db = open(&dir).unwrap();
            let name = [answer as u8 + 1];
            db.create_namespace(&name).unwrap();
            // Before the answers change: a thread that panics asks only once more.
            let before = dir.plan.background_questions.load(Relaxed);
            dir.set(answer, Answer::Right);
            dir.plan.delay.store(200, Relaxed);
            while dir.plan.background_questions.load(Relaxed) == before {
                thread::sleep(Duration::from_millis(1));
            }
            drop(db);
            dir.plan.delay.store(0, Relaxed);
            dir.set(Answer::Right, Answer::Right);
            assert!(dir.is_unused());
        }

        // Openings that fail at each write and each sync.
        let db = open(&dir).unwrap();
        let space = db.namespace(&[1]).unwrap().unwrap();
        for i in 0..30u8 {
            space.put(&[i], &[i; 3000]).unwrap();
        }
        drop(db);
        let mut failures = 0;
        for syncs in [false, true] {
            for at in 0..20 {
                let copy = Slow {
                    disk: dir.disk.snapshot(),
                    ..Slow::default()
                };
                match syncs {
                    true => copy.disk.fail_sync_after(at),
                    false => copy.disk.fail_write_after(at),
                }
                failures += usize::from(open(&copy).map(drop).is_err());
                assert!(copy.is_unused(), "at {at}");
            }
        }
        assert!(failures >= 4, "only {failures} openings failed");
    });
}

/// Nobody asks while there are no writes. The first one after that must not trust
/// an old answer.
#[test]
fn a_disk_that_filled_up_during_a_pause_is_noticed() {
    let _together = together();
    let dir = Slow::default();
    let db = open(&dir).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"1").unwrap();
    thread::sleep(Duration::from_millis(10_300));
    let before = dir.plan.questions.load(Relaxed);
    dir.disk.set_free_space(Some(0));
    thread::sleep(Duration::from_millis(700));
    assert_eq!(dir.plan.questions.load(Relaxed), before, "asked for nobody");
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                assert!(is_full(space.put(b"k", b"2")));
                assert!(is_full(space.delete(b"k")));
            });
        }
    });
    assert_eq!(space.get(b"k").unwrap().unwrap(), b"1");
    dir.disk.set_free_space(None);
    space.put(b"k", b"3").unwrap();
    // The thread asks again.
    thread::sleep(Duration::from_millis(300));
    assert!(dir.plan.background_questions.load(Relaxed) > 0);
}

/// One write needs new pages, and there is room for them. Small writes that end
/// while it asks must not get it refused.
#[test]
fn small_writes_do_not_get_a_growth_refused() {
    let _together = together();
    within(60, || {
        let mut all = Vec::new();
        for (delay, extra) in [(3, 4), (3, 16), (30, 16)] {
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            for t in 0..8u8 {
                space.put(&[t], b"x").unwrap();
            }
            dir.plan.delay.store(delay, Relaxed);
            // Otherwise a fast computer fills 4 MiB with the log, and refusing is right.
            dir.plan.sync.store(u64::from(extra == 4), Relaxed);
            // `extra` MiB more than the reserve.
            dir.leave(RESERVE + extra * MIB);
            let stop = AtomicBool::new(false);
            let mut refused = 0;
            let mut least = u64::MAX;
            thread::scope(|scope| {
                for t in 0..8u8 {
                    let (space, stop) = (&space, &stop);
                    scope.spawn(move || {
                        while !stop.load(Relaxed) {
                            space.put(&[t], b"y").unwrap();
                        }
                    });
                }
                for i in 0..20u8 {
                    // Other programs give back what this test used.
                    dir.disk.set_free_space(Some(RESERVE + extra * MIB));
                    thread::sleep(Duration::from_millis(20));
                    if is_full(space.put(&[100, i], &[i; 60_000])) {
                        refused += 1;
                        least = least.min(dir.disk.free_space().unwrap());
                    }
                }
                stop.store(true, Relaxed);
            });
            let spare = least.saturating_sub(RESERVE) / KIB;
            println!("delay {delay}, extra {extra}: {refused} of 20 refused, {spare} KiB spare");
            all.push(refused);
        }
        assert_eq!(all, [0; 3], "refused with space to spare");
    });
}

/// What the longest write waited for.
struct Longest {
    questions: usize,
    /// Time when no question was in progress.
    other: Duration,
    /// Questions in the background during all writes, and not only this one.
    in_background: usize,
}

/// Times of 64 threads with little space, in microseconds, how many were refused, and the
/// longest write. They write for 1.5 s, or until there were this many `questions`.
fn waits(
    free: u64,
    delay: u64,
    len: usize,
    questions: Option<usize>,
) -> (Vec<u128>, usize, Longest) {
    let dir = Slow::default();
    let db = open(&dir).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for t in 0..64u8 {
        space.put(&[t], b"x").unwrap();
    }
    dir.plan.delay.store(delay, Relaxed);
    dir.leave(free);
    dir.plan.asked.lock().unwrap().clear();
    let refused = AtomicUsize::new(0);
    let times = Mutex::new(Vec::new());
    let longest = Mutex::new((Duration::ZERO, Instant::now()));
    thread::scope(|scope| {
        for t in 0..64u8 {
            let (dir, space, refused) = (&dir, &space, &refused);
            let (times, longest) = (&times, &longest);
            scope.spawn(move || {
                let start = Instant::now();
                let mut mine = Vec::new();
                while match questions {
                    Some(count) => dir.plan.asked.lock().unwrap().len() < 2 * count,
                    None => start.elapsed() < Duration::from_millis(1500),
                } {
                    let write = Instant::now();
                    refused.fetch_add(
                        usize::from(is_full(space.put(&[t], &vec![1; len]))),
                        Relaxed,
                    );
                    let time = write.elapsed();
                    mine.push(time.as_micros());
                    let mut longest = longest.lock().unwrap();
                    *longest = (*longest).max((time, write));
                }
                times.lock().unwrap().extend(mine);
            });
        }
    });
    dir.print_pauses();
    let mut times = times.into_inner().unwrap();
    times.sort_unstable();
    let (time, begin) = longest.into_inner().unwrap();
    let end = begin + time;
    let questions = dir.questions();
    let is_during = |question: &&(Instant, Instant)| question.1 > begin && question.1 <= end;
    let longest = Longest {
        questions: questions.iter().filter(is_during).count(),
        other: time.saturating_sub(dir.time_asking(begin, end)),
        in_background: dir.questions_of(|asked| asked.in_background).len(),
    };
    (times, refused.into_inner(), longest)
}

/// Each refused write asks for itself, one at a time and in order. So a write waits for one
/// question of each other thread, and for one more than that in the background at most.
///
/// Counts questions, because how long each one takes depends on the computer.
#[test]
fn the_line_to_ask_is_as_long_as_the_threads() {
    let _together = together();
    // On the slowest computer so far, a question takes 52 ms here. All of them, with those
    // of the other cases, take about 45 s there. This leaves three times as much.
    within(150, || {
        const HALF: u64 = RESERVE / 2;
        /// A thread that is always passed over only gets its turn when the others stop. So
        /// they go on until long after the limit.
        const QUESTIONS: usize = 400;
        for (what, free, len) in [
            ("no space", HALF - MIB, 10),
            ("half + 2 MiB", HALF + 2 * MIB, 10),
            ("half + 10 MiB", HALF + 10 * MIB, 10),
            ("half + 40 MiB", HALF + 40 * MIB, 10),
            ("1 GiB", 1024 * MIB, 10),
            ("growth refused", RESERVE - 4 * MIB, 20_000),
        ] {
            // In the other cases, not every write asks.
            let (questions, seconds) = match what {
                // The limit of 250 questions takes 13 s on that computer.
                "no space" => (Some(QUESTIONS), 40.0),
                _ => (None, 15.0),
            };
            let (times, refused, longest) = waits(free, 5, len, questions);
            let at = |part: f64| times[((times.len() - 1) as f64 * part) as usize] as f64 / 1000.0;
            println!(
                "{what}: {} writes, {refused} refused, p50 {:.1} ms, p99 {:.1}, max {:.1}",
                times.len(),
                at(0.5),
                at(0.99),
                at(1.0)
            );
            let Longest {
                questions,
                other,
                in_background,
            } = longest;
            println!("  the longest had {questions} questions, and {other:.1?} without any");
            println!("  {in_background} questions in the background");
            // It would only have about 7 turns if it waited for all the others each time.
            assert!(what != "no space" || in_background > 15, "{in_background}");
            assert!(questions <= 250, "{what}: {questions}");
            assert!(other < Duration::from_secs(2), "{what}: {other:?}");
            assert!(at(1.0) < seconds * 1000.0, "{what}");
        }
    });
}

/// How many questions ended during each write that fits, with 64 threads whose writes are
/// refused all the time. Also prints how long they took.
fn fitting_waits(delay: u64, threads: u8, writes: usize) -> Vec<usize> {
    let dir = Slow::default();
    let db = open(&dir).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    dir.plan.delay.store(delay, Relaxed);
    // Too little for a `put`, but not for a `delete`.
    dir.leave(RESERVE / 2 - 2 * MIB);
    dir.plan.asked.lock().unwrap().clear();
    let stop = AtomicBool::new(false);
    let spans = Mutex::new(Vec::new());
    thread::scope(|scope| {
        for t in 0..64u8 {
            let (space, stop) = (&space, &stop);
            scope.spawn(move || {
                while !stop.load(Relaxed) {
                    assert!(is_full(space.put(&[t], b"x")));
                }
            });
        }
        // Until the line is long.
        thread::sleep(NOTICE);
        let fitting: Vec<_> = (0..threads)
            .map(|t| {
                let (space, spans) = (&space, &spans);
                scope.spawn(move || {
                    for _ in 0..writes {
                        let begin = Instant::now();
                        let delete = space.start_delete(&[t]).unwrap();
                        spans.lock().unwrap().push((begin, Instant::now()));
                        delete.wait().unwrap();
                    }
                })
            })
            .collect();
        let results: Vec<_> = fitting.into_iter().map(|thread| thread.join()).collect();
        stop.store(true, Relaxed);
        results.into_iter().for_each(|result| result.unwrap());
    });
    let questions = dir.questions();
    let spans = spans.into_inner().unwrap();
    let ended = |&(begin, end): &(Instant, Instant)| {
        let is_during = |question: &&(Instant, Instant)| question.1 > begin && question.1 <= end;
        questions.iter().filter(is_during).count()
    };
    let mut counts: Vec<_> = spans.iter().map(ended).collect();
    counts.sort_unstable();
    println!(
        "pauses of {delay} ms, {threads} threads: p50 {}, max {} questions, {:.1?}",
        counts[counts.len() / 2],
        counts[counts.len() - 1],
        spans.iter().map(|span| span.1 - span.0).max().unwrap(),
    );
    counts
}

/// A write that fits does not need a question of its own. So it leaves the line at the first
/// answer to a question that began after it came: the one in progress and the next one.
#[test]
fn a_write_that_fits_does_not_wait_for_the_refused() {
    let _together = together();
    within(150, || {
        for threads in [1, 32] {
            let counts = fitting_waits(5, threads, 160 / usize::from(threads));
            // A slow computer can take long to wake a thread. In the line, it would be more
            // than 60 each time that it is needed.
            assert!(counts[counts.len() * 9 / 10] <= 3, "{counts:?}");
            assert!(counts[counts.len() - 1] <= 30, "{counts:?}");
        }
    });
}

/// Many writes go on with the same answer, which had room for only some of them.
#[test]
fn writes_that_share_an_answer_do_not_use_the_reserve() {
    let _together = together();
    within(60, || {
        let dir = Slow::default();
        let db = open(&dir).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        space.put(b"k", &[0; 60_000]).unwrap();
        dir.plan.delay.store(5, Relaxed);
        // One write of each thread would take almost twice as much.
        dir.leave(RESERVE / 2 + 2 * MIB);
        dir.plan.lowest.store(u64::MAX, Relaxed);
        let accepted = AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..64 {
                let (space, accepted) = (&space, &accepted);
                scope.spawn(move || {
                    for i in 0..4u8 {
                        let is_refused = is_full(space.put(b"k", &[i; 60_000]));
                        accepted.fetch_add(usize::from(!is_refused), Relaxed);
                    }
                });
            }
        });
        let accepted = accepted.into_inner();
        let spare = dir.plan.lowest.load(Relaxed) as i64 - (RESERVE / 2) as i64;
        println!(
            "accepted {accepted} of 256, {} KiB above the limit",
            spare / 1024
        );
        assert!(accepted > 10);
        assert!(spare >= 0, "{} KiB below the limit", -spare / 1024);
    });
}

/// The same as [`a_write_that_fits_does_not_wait_for_the_refused`], with slower answers. Only prints, and takes minutes.
#[test]
fn how_long_a_write_that_fits_waits() {
    if std::env::var_os("NOETHER_LONG_WAITS").is_none() {
        return;
    }
    let _alone = alone();
    for delay in [5, 50, 100] {
        for threads in [1, 32] {
            // Enough for one thread alone to use up an answer.
            fitting_waits(delay, threads, 160 / usize::from(threads));
        }
    }
}

/// A question that fails or panics does not hold back those that wait for their turn.
#[test]
fn a_failed_question_does_not_stop_the_line() {
    let _together = together();
    within(60, || {
        for others in [Answer::Fail, Answer::Panic] {
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            dir.leave(0);
            dir.plan.delay.store(5, Relaxed);
            dir.set(Answer::Right, others);
            thread::scope(|scope| {
                for t in 0..16u8 {
                    let space = &space;
                    scope.spawn(move || {
                        for _ in 0..5 {
                            let put = || space.put(&[t], b"x");
                            match (others, catch_unwind(AssertUnwindSafe(put))) {
                                (Answer::Fail, Ok(Err(Error::Io(_)))) => {}
                                (Answer::Panic, Err(_)) => {}
                                (_, result) => panic!("{:?}", result.is_ok()),
                            }
                        }
                    });
                }
            });
            dir.set(Answer::Right, Answer::Right);
            dir.leave(1024 * MIB);
            space.put(b"k", b"v").unwrap();
        }
    });
}

/// The log moves to new segments and loses the old ones while questions are on their
/// way, and never uses the half of the reserve that is not for it.
#[test]
fn segment_changes_are_counted() {
    let _together = together();
    within(60, || {
        for seed in 0..6u64 {
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            for t in 0..12u8 {
                space.put(&[t], &[1; 60_000]).unwrap();
            }
            for t in 12..48u8 {
                space.put(&[t], &[1; 60_000]).unwrap();
                space.delete(&[t]).unwrap();
            }
            db.checkpoint().unwrap();
            dir.plan.late.store(20 + 30 * (seed % 3), Relaxed);
            // More than two segments of 4 MiB.
            dir.leave(RESERVE / 2 + (9 + seed) * MIB);
            dir.plan.lowest.store(u64::MAX, Relaxed);
            let (accepted, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
            thread::scope(|scope| {
                for t in 0..12u8 {
                    let (space, accepted, refused) = (&space, &accepted, &refused);
                    scope.spawn(move || {
                        for i in 0..60 {
                            let full = is_full(space.put(&[t], &[i; 60_000]));
                            let count = if full { refused } else { accepted };
                            count.fetch_add(1, Relaxed);
                        }
                    });
                }
            });
            let spare = dir.plan.lowest.load(Relaxed) as i64 - (RESERVE / 2) as i64;
            let (accepted, refused) = (accepted.into_inner(), refused.into_inner());
            println!(
                "seed {seed}: accepted {accepted}, refused {refused}, {} KiB",
                spare / 1024
            );
            assert!(accepted > 100);
            assert!(spare >= 0, "{} bytes below the limit", -spare);
            db.verify_shared().unwrap();
        }
    });
}

/// Like [`an_answer_older_than_the_writes_does_not_bring_space_back`], for the data
/// file, also when a growth stops halfway.
#[test]
fn an_answer_older_than_a_growth_does_not_bring_space_back() {
    let _together = together();
    for short in [None, Some(200_000)] {
        let dir = Slow::default();
        let db = open(&dir).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        space.put(b"k", b"1").unwrap();
        dir.leave(RESERVE + 6 * MIB);
        dir.plan.lowest_growth.store(u64::MAX, Relaxed);
        dir.plan.late.store(200, Relaxed);
        let (mut accepted, mut refused) = (0, 0);
        for cycle in 0..6u8 {
            let before = dir.plan.background_questions.load(Relaxed) / 2;
            while dir.plan.background_questions.load(Relaxed) / 2 == before {
                thread::sleep(Duration::from_millis(1));
            }
            *dir.plan.short_growth.lock().unwrap() = short;
            let armed = short.is_some() && cycle == 0;
            for i in 0..23u8 {
                match is_full(space.put(&[cycle, i], &[i; 60_000])) {
                    true => refused += 1,
                    false => accepted += 1,
                }
            }
            assert!(!armed || dir.plan.short_growth.lock().unwrap().is_none());
        }
        let lowest = dir.plan.lowest_growth.load(Relaxed);
        let spare = (lowest as i64 - RESERVE as i64) / KIB as i64;
        println!("{short:?}: accepted {accepted}, refused {refused}, {spare} KiB above");
        assert!(accepted > 30 && refused > 0);
        assert!(spare >= 0, "{} KiB below the limit", -spare);
        db.verify_shared().unwrap();
    }
}

/// Many more writes than threads are on their way to the log, with little space. What
/// was accepted fits, without the half of the reserve that is not for the log, and
/// the checkpoint and the closing still work.
#[test]
fn accepted_writes_that_nobody_waits_for_always_fit() {
    let _together = together();
    within(60, || {
        for (sync, delay, extra) in [(0, 0, 3), (5, 0, 9), (5, 20, 12), (30, 5, 12), (30, 50, 20)] {
            let context = format!("sync {sync}, delay {delay}, extra {extra}");
            let dir = Slow::default();
            let db = open(&dir).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            // Free pages, so that only the log grows from here on.
            for t in 0..40u8 {
                space.put(&[t], &[1; 60_000]).unwrap();
            }
            for t in 0..20u8 {
                space.delete(&[t]).unwrap();
            }
            db.checkpoint().unwrap();
            dir.plan.sync.store(sync, Relaxed);
            dir.plan.delay.store(delay, Relaxed);
            dir.leave(RESERVE / 2 + extra * MIB);
            dir.plan.lowest.store(u64::MAX, Relaxed);
            let (accepted, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
            let (told, failed) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
            thread::scope(|scope| {
                for t in 20..26u8 {
                    let (space, accepted, refused) = (&space, &accepted, &refused);
                    let (told, failed) = (&told, &failed);
                    scope.spawn(move || {
                        for i in 0..80 {
                            match space.start_put(&[t], &[i; 60_000]) {
                                Ok(put) => {
                                    accepted.fetch_add(1, Relaxed);
                                    let (told, failed) = (Arc::clone(told), Arc::clone(failed));
                                    put.then(move |result| {
                                        failed.fetch_add(usize::from(result.is_err()), Relaxed);
                                        told.fetch_add(1, Relaxed);
                                    });
                                }
                                Err(Error::DiskFull) => _ = refused.fetch_add(1, Relaxed),
                                Err(e) => panic!("{e}"),
                            }
                        }
                    });
                }
            });
            db.checkpoint().unwrap();
            db.verify_shared().unwrap();
            let (accepted, refused) = (accepted.into_inner(), refused.into_inner());
            db.close().unwrap();
            let spare = dir.plan.lowest.load(Relaxed) as i64 - (RESERVE / 2) as i64;
            println!(
                "{context}: accepted {accepted}, refused {refused}, {} KiB",
                spare / 1024
            );
            assert_eq!(told.load(Relaxed), accepted, "{context}");
            assert_eq!(failed.load(Relaxed), 0, "{context}");
            assert!(spare >= 0, "{context}: {} bytes below the limit", -spare);
        }
    });
}

/// The disk stops, so the writes wait and the system knows nothing about them. New
/// answers must not bring their space back.
#[test]
fn writes_that_wait_for_the_disk_keep_their_space() {
    let _together = together();
    within(60, || {
        let dir = Slow::default();
        let db = open(&dir).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        for _ in 0..3 {
            space.put(b"k", &[1; 60_000]).unwrap();
        }
        db.checkpoint().unwrap();
        space.put(b"k", &[1; 60_000]).unwrap();
        let extra = 700 * KIB;
        dir.leave(RESERVE / 2 + extra);
        dir.plan.lowest.store(u64::MAX, Relaxed);
        dir.disk.hold_syncs();
        let mut accepted = 0;
        for i in 0..30u8 {
            match space.start_put(b"k", &[i; 60_000]) {
                Ok(put) => {
                    put.then(|result| result.unwrap());
                    accepted += 1;
                }
                Err(Error::DiskFull) => break,
                Err(e) => panic!("{e}"),
            }
            // Long enough for the thread to ask again.
            if i % 3 == 0 {
                thread::sleep(Duration::from_millis(120));
            }
        }
        dir.disk.release_syncs();
        db.close().unwrap();
        println!("accepted {accepted}");
        assert!(accepted >= 5, "refused too early, after {accepted}");
        assert!(accepted * 60_000 <= extra, "accepted {accepted}");
        assert!(dir.plan.lowest.load(Relaxed) >= RESERVE / 2);
    });
}
