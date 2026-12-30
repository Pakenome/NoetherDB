//! Writes go on when the segment in use alone reaches the limit of the log.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, Rng};
use noether_storage::{Db, Options};

const MIB: u64 = 1 << 20;
/// Only what never ends takes this long, even with one slow processor.
const PATIENCE: Duration = Duration::from_secs(240);
/// Of the log, with the header and the end of the last page.
const BATCH: u64 = 4 * MIB + 8192;

type Disks = (Disk, Disk);

fn open((data, log): &Disks, limit: u64) -> Db<Disk> {
    let mut options = Options::default().with_max_log_size(limit);
    options.max_write_delay = Duration::from_millis(1);
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

fn segments(log: &Disk) -> Vec<u64> {
    let log = log.snapshot();
    let names = log.names().into_iter();
    names.map(|name| log.contents(&name).len() as u64).collect()
}

/// Fails if `run` does not end, instead of waiting for it.
fn must_end<T: Send + 'static>(what: &str, run: impl FnOnce() -> T + Send + 'static) -> T {
    let (tell, told) = channel();
    thread::spawn(move || tell.send(run()));
    let result = told.recv_timeout(PATIENCE);
    result.unwrap_or_else(|_| panic!("{what}: it stopped"))
}

/// Writes enough for several checkpoints with the smaller limits, and checks everything after a power cut.
fn works(disks: &Disks, limit: u64, context: &str) {
    let count = (3 * limit).min(24 * MIB) / 60_000;
    let copy = disks.0.snapshot_both(&disks.1);
    let (data, log) = must_end(context, move || {
        let db = open(&copy, limit);
        let space = db.namespace(b"a").unwrap().unwrap();
        for i in 0..count {
            space.put(&[b'w', i as u8], &[i as u8; 60_000]).unwrap();
        }
        let crashed = copy.0.crash_both(&copy.1, &mut Rng(limit));
        drop(db);
        let log: u64 = segments(&copy.1).iter().sum();
        assert!(log <= limit + BATCH, "{log} bytes");
        crashed
    });
    must_end(&format!("{context}, after the power cut"), move || {
        let db = open(&(data, log), limit);
        db.verify_shared().unwrap();
        let space = db.namespace(b"a").unwrap().unwrap();
        for i in 0..count.min(256) {
            let value = space.get(&[b'w', i as u8]).unwrap().unwrap();
            assert!(value.iter().all(|byte| *byte == value[0]));
        }
    });
}

/// From here on, everything goes to the next batch, until the syncs are released.
fn hold(db: &Db<Disk>, log: &Disk) {
    db.create_namespace(b"a").unwrap();
    db.create_namespace(b"b").unwrap();
    log.hold_syncs();
    let space = db.namespace(b"a").unwrap().unwrap();
    space.start_put(b"first", b"1").unwrap().then(drop);
    log.wait_for_held_sync();
}

fn put(db: &Db<Disk>, size: usize, i: u32) {
    // The small ones replace the only value of a namespace. With the others, some would
    // split or tidy up a full page, and that takes more than what is left for them.
    let (name, i_key) = match SIZES[size] {
        SMALL => (b"b", 0),
        _ => (b"a", i),
    };
    let space = db.namespace(name).unwrap().unwrap();
    let key = [&[size as u8][..], &i_key.to_be_bytes()].concat();
    let put = space.start_put(&key, &vec![i as u8; SIZES[size]]).unwrap();
    put.then(|result| result.unwrap());
}

/// Each one fills what the larger ones could not.
const SIZES: [usize; 3] = [60_000, 3000, SMALL];
const SMALL: usize = 10;
/// How many of each size are left out of the batch. The same writes take some hundred bytes
/// less in about one of 100 databases, because of the random bytes in the identities of
/// the values. What fits in one of those may not fit in another database.
const SPARE: [u32; 3] = [1, 1, 30];

/// How many writes of each size fit in one batch of any database, after the larger ones.
/// Nothing tells when a write started to wait for room, so the ones that take longer than
/// `quiet` are taken as waiting. A busy processor can make this too few.
fn how_many_fit(quiet: Duration) -> [u32; 3] {
    let mut fit = [0; 3];
    for size in 0..SIZES.len() {
        fit[size] = how_many_more_fit(quiet, fit, size).saturating_sub(SPARE[size]);
    }
    fit
}

/// The writes that are counted come from the same thread as those before them, in the same
/// order as in [`after_a_batch`]. In another order they can take more room, and there a write
/// without room would wait forever.
fn how_many_more_fit(quiet: Duration, fit: [u32; 3], size: usize) -> u32 {
    let disks = Disks::default();
    let db = open(&disks, 1024 * MIB);
    hold(&db, &disks.1);
    put_all(&db, fit);
    let started = AtomicU32::new(0);
    let released = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            // Waits for room at some point.
            for i in 0.. {
                put(&db, size, i);
                if released.load(SeqCst) {
                    break;
                }
                started.store(i + 1, SeqCst);
            }
        });
        let mut last = None;
        // Maybe not even one fits.
        while last != Some(started.load(SeqCst)) {
            last = Some(started.load(SeqCst));
            thread::sleep(quiet);
        }
        released.store(true, SeqCst);
        disks.1.release_syncs();
    });
    started.into_inner()
}

fn put_all(db: &Db<Disk>, fit: [u32; 3]) {
    for (size, count) in fit.into_iter().enumerate() {
        (0..count).for_each(|i| put(db, size, i));
    }
}

/// A database whose last batch has these writes, and nothing after it.
fn after_a_batch(limit: u64, fit: [u32; 3]) -> (Disks, Db<Disk>) {
    let disks = Disks::default();
    let db = open(&disks, limit);
    hold(&db, &disks.1);
    put_all(&db, fit);
    disks.1.release_syncs();
    // Returns once the batch is durable, also when the count was too low and this key is
    // not there.
    let space = db.namespace(b"a").unwrap().unwrap();
    space.get(&[0; 5]).unwrap();
    drop(space);
    (disks, db)
}

fn is_full(disks: &Disks) -> bool {
    *segments(&disks.1).last().unwrap() >= 4 * MIB
}

/// Nothing else waits when the batch ends, so nothing else makes the log leave it.
#[test]
fn a_full_batch_does_not_stop_the_writes() {
    // With a busy processor, a write can seem to wait too early.
    let quiet = [300, 1000, 4000, 16_000].map(Duration::from_millis);
    let mut tries = quiet.into_iter().map(|quiet| {
        let context = format!("quiet for {quiet:?}");
        must_end(&format!("{context}, counting"), move || how_many_fit(quiet))
    });
    let fit = tries.find(|&fit| {
        let run = move || is_full(&after_a_batch(MIB, fit).0);
        must_end(&format!("{fit:?} writes in a batch"), run)
    });
    let fit = fit.expect("the batch was never full");
    println!("{fit:?} writes");
    for limit in [1, 2, 4, 8].map(|mib| mib * MIB) {
        let context = format!("limit {limit}");
        let what = format!("{context}, {fit:?} writes in a batch");
        let (disks, db) = must_end(&what, move || after_a_batch(limit, fit));
        println!("{context}: {:?}", segments(&disks.1));
        assert!(is_full(&disks), "{context}");
        must_end(&context, move || {
            let space = db.namespace(b"a").unwrap().unwrap();
            for i in 0..100u8 {
                space.put(&[b'l', i], &[i; 60_000]).unwrap();
            }
        });
        works(&disks, limit, &context);
    }
}

/// The segment in use comes from a time with a larger limit.
#[test]
fn a_smaller_limit_later_does_not_stop_the_writes() {
    for closes in [true, false] {
        let disks = Disks::default();
        let db = open(&disks, 1024 * MIB);
        let space = db.create_namespace(b"a").unwrap();
        for i in 0..250u32 {
            space.put(&i.to_be_bytes(), &[7; 60_000]).unwrap();
        }
        let disks = match closes {
            true => {
                db.close().unwrap();
                disks
            }
            false => disks.0.crash_both(&disks.1, &mut Rng(3)),
        };
        let lens = segments(&disks.1);
        println!("closed {closes}: {lens:?}");
        assert!(lens.len() == 1 && lens[0] > 8 * MIB);
        for limit in [1, 8, 64].map(|mib| mib * MIB) {
            works(&disks, limit, &format!("closed {closes}, limit {limit}"));
        }
    }
}

/// The power goes out at any moment while the log leaves the large segment and removes it.
#[test]
fn a_crash_while_leaving_the_large_segment_loses_nothing() {
    const WRITES: u8 = 6;
    // A little more than the limit.
    const OLD: u8 = 20;
    let start = Disks::default();
    let db = open(&start, 1024 * MIB);
    let space = db.create_namespace(b"a").unwrap();
    for i in 0..OLD {
        space.put(&[b'o', i], &[i; 60_000]).unwrap();
    }
    let start = start.0.snapshot_both(&start.1);
    let counts = [const { AtomicU32::new(0) }; 3];
    let [cuts, left, removed] = &counts;
    let run = |which: usize, syncs: bool| {
        // Every moment at first, and then some of them.
        for at in (0..25).chain((25..).step_by(61)) {
            let context = format!("disk {which}, syncs {syncs}, at {at}");
            let disks = start.0.snapshot_both(&start.1);
            let db = open(&disks, MIB);
            let disk = if which == 0 { &disks.0 } else { &disks.1 };
            match syncs {
                true => disk.fail_sync_after(at),
                false => disk.fail_write_after(at),
            }
            let (stopped, confirmed) = must_end(&context, move || {
                let space = db.namespace(b"a").unwrap().unwrap();
                let put = |i: &u8| space.put(&[b'n', *i], &[*i; 60_000]).is_ok();
                let confirmed = (0..WRITES).take_while(put).count() as u8;
                // The large segment is removed at the end of a checkpoint.
                let failed = db.checkpoint().is_err();
                (failed.then_some(()), confirmed)
            });
            for seed in 0..2 {
                let crashed = disks.0.crash_both(&disks.1, &mut Rng(seed));
                let lens = segments(&crashed.1);
                left.fetch_add(u32::from(lens.len() > 1 && lens[0] > MIB), SeqCst);
                removed.fetch_add(u32::from(lens[0] <= MIB), SeqCst);
                let db = open(&crashed, MIB);
                db.verify_shared().unwrap();
                let space = db.namespace(b"a").unwrap().unwrap();
                let old = (0..OLD).map(|i| (b'o', i));
                for (kind, i) in old.chain((0..confirmed).map(|i| (b'n', i))) {
                    let value = space.get(&[kind, i]).unwrap();
                    assert!(value == Some(vec![i; 60_000]), "{context}: lost {i}");
                }
                must_end(&context, move || {
                    let space = db.namespace(b"a").unwrap().unwrap();
                    for i in 0..20u8 {
                        space.put(&[b'w', i], &[i; 60_000]).unwrap();
                    }
                });
            }
            cuts.fetch_add(1, SeqCst);
            if stopped.is_none() {
                break;
            }
        }
    };
    thread::scope(|scope| {
        for (which, syncs) in [(0, true), (0, false), (1, true), (1, false)] {
            let run = &run;
            scope.spawn(move || run(which, syncs));
        }
    });
    let [cuts, left, removed] = counts.map(AtomicU32::into_inner);
    println!("{cuts} cuts, {left} between the segments, {removed} after the removal");
    assert!(cuts > 20 && left > 0 && removed > 0);
}

/// Without a checkpoint that ends, writes wait at the limit, and go on after it.
#[test]
fn writes_wait_at_the_limit() {
    must_end("at the limit", wait_at_the_limit);
}

fn wait_at_the_limit() {
    const LIMIT: u64 = 2 * MIB;
    let disks = Disks::default();
    let db = open(&disks, LIMIT);
    db.create_namespace(b"a").unwrap();
    disks.0.hold_syncs();
    let size = || segments(&disks.1).iter().sum::<u64>();
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let space = db.namespace(b"a").unwrap().unwrap();
            for i in 0..400u32 {
                space.put(&i.to_be_bytes(), &[7; 60_000]).unwrap();
            }
        });
        while size() < LIMIT && !writer.is_finished() {
            thread::sleep(Duration::from_millis(5));
        }
        // The same writes in another database, where nothing waits. By the end, the writer
        // had its turns too, however slow the computer is, and would be far past the limit.
        let other = Disks::default();
        let free = open(&other, 1024 * MIB);
        let space = free.create_namespace(b"a").unwrap();
        let start = Instant::now();
        for i in 0.. {
            if i >= 200 && start.elapsed() > Duration::from_secs(1) {
                break;
            }
            space
                .put(&(i % 400u32).to_be_bytes(), &[7; 60_000])
                .unwrap();
        }
        let (size, ended) = (size(), writer.is_finished());
        disks.0.release_syncs();
        writer.join().unwrap();
        // There is only one write at a time.
        assert!(!ended && size < LIMIT + MIB, "{size} bytes, ended: {ended}");
    });
}
