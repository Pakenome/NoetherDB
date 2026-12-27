//! What programs that use the storage depend on, apart from what it stores.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use noether_storage::{Db, Options};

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
