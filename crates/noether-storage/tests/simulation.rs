//! The database without threads, with time and random bytes from a seed.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use common::Disk;
use noether_storage::{Db, Options};

#[test]
fn what_the_threads_do_is_done_by_the_caller() {
    let (data, log) = <(Disk, Disk)>::default();
    let mut options = Options::default();
    options.cache_pages = 256;
    options.max_log_size = 1 << 20;
    let open = |seed| Db::open_simulated(data.clone(), log.clone(), options, seed).unwrap();
    let db = open(1);
    let space = db.create_namespace(b"a").unwrap();
    for i in 0..2000u16 {
        space.put(&i.to_be_bytes(), &[1; 3000]).unwrap();
    }
    // Without checkpoints, the log would have all of it.
    let size: usize = log
        .names()
        .iter()
        .map(|name| log.contents(name).len())
        .sum();
    assert!(size < 3 << 20, "{size}");
    // Frees the pages of the removed namespace while it reads another.
    assert!(db.verify().unwrap().pages > 1000);
    db.remove_namespace(b"a").unwrap();
    let other = db.create_namespace(b"b").unwrap();
    for _ in 0..1000 {
        other.get(b"k").unwrap();
    }
    assert_eq!(db.verify().unwrap().pages, 2);
    db.close().unwrap();
    assert_eq!(open(2).verify().unwrap().pages, 2);
}
