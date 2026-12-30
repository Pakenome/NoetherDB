//! Little free space, or none, on the disk.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use common::{Disk, SimFile};
use noether_storage::{Db, Error, Options};
use noether_wal::{Dir, StdDir};

const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
const PATIENCE: Duration = Duration::from_secs(120);

fn options(max_log_size: u64) -> Options {
    let mut options = Options::default();
    options.cache_pages = 2048;
    options.max_log_size = max_log_size;
    options.reserve = RESERVE;
    options
}

/// The data and the log are on the same disk.
fn open(disk: &Disk, max_log_size: u64) -> Result<Db<Disk>, Error> {
    Db::open_in(disk.clone(), disk.clone(), options(max_log_size))
}

/// Changes the free space and waits until the database has to notice it.
fn leave(disk: &Disk, free: u64) {
    disk.set_free_space(Some(free));
    thread::sleep(Duration::from_millis(600));
}

fn is_full<T>(result: Result<T, Error>) -> bool {
    match result {
        Ok(_) => false,
        Err(Error::DiskFull) => true,
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn the_reserve_only_refuses_what_needs_new_pages() {
    let disk = Disk::default();
    let db = open(&disk, MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    leave(&disk, RESERVE + 4 * MIB);
    let size = |of: &str| -> usize {
        let disk = disk.snapshot();
        let names = disk.names().into_iter().filter(|name| name.ends_with(of));
        names.map(|name| disk.contents(&name).len()).sum()
    };
    // More than this would be space of the reserve, even if the whole log went away.
    let most = size("data") + 4 * MIB as usize + size(".wal");
    let mut count = 0u32;
    loop {
        while !is_full(space.put(&count.to_be_bytes(), &[count as u8; 3000])) {
            count += 1;
            assert!(size("data") <= most, "used the reserve after {count}");
        }
        // A checkpoint gives back the space of the log, at any moment. After this one
        // there is nothing else to give back, until there are more writes.
        db.checkpoint().unwrap();
        if is_full(space.put(&count.to_be_bytes(), &[count as u8; 3000])) {
            break;
        }
        count += 1;
    }
    assert!(count > 500, "refused after {count} writes");
    assert!(is_full(space.put(b"new", &[1; 60_000])));

    for i in 0..count {
        let key = i.to_be_bytes();
        assert_eq!(space.get(&key).unwrap(), Some(vec![i as u8; 3000]));
        space.put(&key, &[!(i as u8); 10]).unwrap();
    }
    for i in 0..count / 2 {
        space.delete(&i.to_be_bytes()).unwrap();
    }
    // The pages that were freed can be used again.
    space.put(b"new", &[1; 60_000]).unwrap();
    assert_eq!(db.verify_shared().unwrap().leaked, 0);
    db.close().unwrap();

    let db = open(&disk, MIB).unwrap();
    let space = db.namespace(b"a").unwrap().unwrap();
    assert_eq!(space.get(b"new").unwrap(), Some(vec![1; 60_000]));
    assert_eq!(
        db.verify_shared().unwrap().keys,
        u64::from(count - count / 2) + 1
    );
}

/// Several threads write much more than what is left, so the log has to shrink.
#[test]
fn the_log_makes_room_for_itself() {
    let disk = Disk::default();
    let db = open(&disk, 256 * MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    let write = |rounds: u32| {
        thread::scope(|scope| {
            for t in 0..4u8 {
                let space = &space;
                scope.spawn(move || {
                    for i in 0..rounds {
                        space.put(&[t, i as u8 % 4], &[i as u8; 60_000]).unwrap();
                    }
                });
            }
        });
    };
    write(200);
    leave(&disk, RESERVE / 2 + 2 * MIB);
    write(300);
    // Too little for any write, until a checkpoint removes the old segments.
    disk.set_free_space(None);
    write(200);
    leave(&disk, RESERVE / 4 - MIB);
    write(1);
    db.verify_shared().unwrap();
}

/// Whoever fills the disk up to the reserve cannot use the log to stop everyone's
/// writes, however large it is allowed to be.
#[test]
fn one_user_cannot_use_up_the_reserve() {
    let disk = Disk::default();
    let db = open(&disk, 1024 * MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", &[0; 60_000]).unwrap();
    space.put(b"k", &[1; 60_000]).unwrap();
    leave(&disk, RESERVE);
    for i in 0..2000 {
        space.put(b"k", &[i as u8; 60_000]).unwrap();
        space.delete(b"k").unwrap();
    }
}

#[test]
fn a_disk_without_any_space_only_stops_writes() {
    let disk = Disk::default();
    let db = open(&disk, MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for i in 0..200u8 {
        space.put(&[i], &[i; 3000]).unwrap();
    }
    leave(&disk, 0);
    let check = |db: &Db<Disk>| {
        let space = db.namespace(b"a").unwrap().unwrap();
        for _ in 0..20 {
            assert!(is_full(space.put(&[1], b"other")));
            assert!(is_full(space.delete(&[1])));
            assert!(is_full(db.create_namespace(b"b")));
        }
        for i in 0..200u8 {
            assert_eq!(space.get(&[i]).unwrap(), Some(vec![i; 3000]));
        }
        assert_eq!(db.verify_shared().unwrap().leaked, 0);
    };
    check(&db);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = open(&disk, MIB).unwrap();
    check(&db);
    // Also after a crash.
    drop(db);
    let db = open(&disk, MIB).unwrap();
    check(&db);

    disk.set_free_space(None);
    let space = db.namespace(b"a").unwrap().unwrap();
    space.put(&[1], b"other").unwrap();
    assert_eq!(space.get(&[1]).unwrap().unwrap(), b"other");
}

/// The growth of the file can be lost in a crash, and other programs can take that
/// space before the database comes back.
#[test]
fn recovery_without_space_can_be_repeated_later() {
    let disk = Disk::default();
    let db = open(&disk, 16 * MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for i in 0..200u8 {
        space.put(&[i], &[i; 3000]).unwrap();
    }
    for pages in [2, 3, 65, 66, 130, 200] {
        let after = disk.snapshot();
        let mut data = after.contents("data");
        assert!(data.len() > pages * 4096);
        data.truncate(pages * 4096);
        after.set_contents("data", data);
        after.set_free_space(Some(0));
        for _ in 0..3 {
            assert!(is_full(open(&after, 16 * MIB)));
        }
        after.set_free_space(Some(2 * MIB));
        let db = open(&after, 16 * MIB).unwrap();
        let space = db.namespace(b"a").unwrap().unwrap();
        for i in 0..200u8 {
            assert_eq!(space.get(&[i]).unwrap(), Some(vec![i; 3000]));
        }
        db.verify_shared().unwrap();
        db.close().unwrap();
    }
}

/// Whichever of its two steps has no space, a refused namespace leaves nothing.
#[test]
fn a_refused_namespace_leaves_nothing_behind() {
    // How many pages are left when a page of names has to be split.
    for used in 0..24u8 {
        let disk = Disk::default();
        let db = open(&disk, MIB).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        for i in 0..used {
            space.put(&[i], &[i; 3000]).unwrap();
        }
        disk.set_free_space(Some(RESERVE + 2 * MIB));
        let mut count = 0u32;
        loop {
            let mut name = vec![0; 230];
            name[..4].copy_from_slice(&count.to_be_bytes());
            if is_full(db.create_namespace(&name)) {
                assert!(db.namespace(&name).unwrap().is_none());
                break;
            }
            count += 1;
        }
        assert!(count > 0);
        assert_eq!(db.verify_shared().unwrap().leaked, 0, "with {used} pages");
    }
}

/// Disk that notes which threads ask for the free space.
#[derive(Clone, Default)]
struct Watched {
    disk: Disk,
    asked: Arc<Mutex<Vec<ThreadId>>>,
}

impl Dir for Watched {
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
        self.asked.lock().unwrap().push(thread::current().id());
        self.disk.free_space()
    }
}

/// Asking can take longer than the write itself.
#[test]
fn writes_do_not_ask_for_the_free_space() {
    let dir = Watched::default();
    let db = Db::open_in(dir.clone(), dir.clone(), options(MIB)).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    let me = thread::current().id();
    let start = Instant::now();
    loop {
        dir.asked.lock().unwrap().clear();
        let late = how_late(Duration::from_secs(3), || {
            space.put(b"k", b"v").unwrap();
            thread::sleep(Duration::from_millis(1));
        });
        let asked = std::mem::take(&mut *dir.asked.lock().unwrap());
        // The other thread was probably late too, so this measured nothing. Without this
        // proof, a second chance would hide a thread that asks too rarely. With the 100 ms
        // between two questions, this stays below the 500 ms after which a write asks.
        if late > Duration::from_millis(350) {
            assert!(start.elapsed() < PATIENCE, "never had enough processor");
            continue;
        }
        let here = asked.iter().filter(|id| **id == me).count();
        let all = asked.len();
        assert!(here <= 2, "asked {here} times in {all} by a write");
        assert!(all >= 6, "asked only {all} times");
        return;
    }
}

/// Repeats `run` for this long. Tells how late a thread was that sleeps meanwhile as the one
/// that asks does.
fn how_late(time: Duration, mut run: impl FnMut()) -> Duration {
    const SLEEP: Duration = Duration::from_millis(100);
    let is_over = AtomicBool::new(false);
    thread::scope(|scope| {
        let sleeper = scope.spawn(|| {
            let mut latest = Duration::ZERO;
            while !is_over.load(SeqCst) {
                let start = Instant::now();
                thread::park_timeout(SLEEP);
                latest = latest.max(start.elapsed().saturating_sub(SLEEP));
            }
            latest
        });
        let start = Instant::now();
        while start.elapsed() < time {
            run();
        }
        is_over.store(true, SeqCst);
        sleeper.join().unwrap()
    })
}

#[test]
fn asks_the_real_disk() {
    let path = std::env::temp_dir().join(format!("noether-space-{}", std::process::id()));
    let dir = StdDir::open(&path).unwrap();
    let free = dir.free_space();
    drop(dir);
    std::fs::remove_dir_all(&path).unwrap();
    assert!(free.unwrap() > 0);
}
