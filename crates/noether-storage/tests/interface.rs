//! What programs that use the storage depend on, apart from what it stores.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::time::Duration;

use noether_storage::{Db, Error, Names, Namespace, Options, Pending, Quota, Report, Scan};

/// A directory that is removed at the end.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let path = path.join(format!("{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        Folder(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn an_incomplete_end_of_the_log_is_reported_once() {
    let folder = Folder::new("discarded");
    let open = || Db::open(&folder.0, Options::default()).unwrap();
    let db = open();
    assert_eq!(db.discarded(), None);
    db.create_namespace(b"a").unwrap();
    // Without closing it, as in a crash.
    drop(db);
    let segments = fs::read_dir(folder.0.join("wal")).unwrap();
    let mut segments = segments.map(|entry| entry.unwrap().path());
    let log = segments.find(|path| path.extension().is_some_and(|end| end == "wal"));
    let mut log = OpenOptions::new().append(true).open(log.unwrap()).unwrap();
    log.write_all(&[7; 100]).unwrap();
    drop(log);
    let db = open();
    assert_eq!(db.discarded().unwrap().bytes, 100);
    assert!(db.namespace(b"a").unwrap().is_some());
    db.close().unwrap();
    assert_eq!(open().discarded(), None);
}

/// It only has to compile.
#[test]
fn everything_can_be_used_from_other_threads() {
    fn check<T: Send + Sync>() {}
    check::<Db>();
    check::<Namespace<'_>>();
    check::<Pending<'_, Option<Vec<u8>>>>();
    check::<Error>();
    check::<Options>();
    check::<Names>();
    check::<Scan>();
    check::<Report>();
    check::<Quota>();
}

#[test]
fn nothing_shows_user_data() {
    let folder = Folder::new("debug");
    let db = Db::open(&folder.0, Options::default()).unwrap();
    let space = db.create_namespace(b"secret").unwrap();
    let put = space.start_put(b"secret", b"secret").unwrap();
    let mut shown = format!("{db:?} {space:?} {put:?}");
    put.wait().unwrap();
    let get = space.start_get(b"secret").unwrap();
    shown += &format!("{get:?}");
    assert_eq!(get.wait().unwrap().as_deref(), Some(&b"secret"[..]));
    let names = db.list_namespaces(Bound::Unbounded, 10).unwrap();
    assert_eq!(names.names, [b"secret"]);
    let scan = space.range_scan(Bound::Unbounded, Bound::Unbounded, 10, 100);
    shown += &format!("{names:?} {:?}", scan.unwrap());
    let twice = db.create_namespace(b"secret").unwrap_err();
    shown += &format!("{twice:?} {twice}");
    // Also as a list of bytes: `s` and `e` are 115 and 101.
    for hidden in ["secret", "115", "101"] {
        assert!(!shown.contains(hidden), "{shown}");
    }
    assert!(shown.contains("names: 1"), "{shown}");
}

#[test]
fn each_option_changes_only_itself() {
    let values = |o: &Options| (o.cache_pages, o.max_log_size, o.max_write_delay, o.reserve);
    let old = values(&Options::default());
    let delay = Duration::from_secs(5);
    let cache = values(&Options::default().with_cache_pages(300));
    assert_eq!(cache, (300, old.1, old.2, old.3));
    let log = values(&Options::default().with_max_log_size(2 << 20));
    assert_eq!(log, (old.0, 2 << 20, old.2, old.3));
    let wait = values(&Options::default().with_max_write_delay(delay));
    assert_eq!(wait, (old.0, old.1, delay, old.3));
    let reserve = values(&Options::default().with_reserve(1 << 30));
    assert_eq!(reserve, (old.0, old.1, old.2, 1 << 30));
}
