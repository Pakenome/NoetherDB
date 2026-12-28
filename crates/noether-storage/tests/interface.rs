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

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(u32::MAX, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 & (crc & 1).wrapping_neg())
        })
    })
}

/// The only file in `dir` with this extension or name.
fn file(dir: &Path, end: &str) -> PathBuf {
    let files = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path());
    let mut files = files.filter(|path| path.to_str().unwrap().ends_with(end));
    let found = files.next().unwrap();
    assert_eq!(files.next(), None);
    found
}

/// Each kind of damage is told with the error that a program expects, with its cause if
/// it is in the log, and never with user data.
#[test]
fn each_damage_has_its_own_error() {
    use std::error::Error as _;
    type Damage = fn(&Path, &Path);
    type Check = fn(&Error) -> bool;
    let in_log: Check = |e| {
        matches!(
            e,
            Error::Corrupt {
                page: None,
                cause: Some(_),
                ..
            }
        )
    };
    let in_data: Check = |e| matches!(e, Error::Corrupt { cause: None, .. });
    let version: Check = |e| matches!(e, Error::UnsupportedVersion);
    let cases: [(&str, Damage, Check); 6] = [
        (
            "a damaged log",
            |dir, _| {
                let log = file(&dir.join("wal"), ".wal");
                let mut bytes = fs::read(&log).unwrap();
                bytes[70] ^= 1;
                fs::write(log, bytes).unwrap();
            },
            in_log,
        ),
        (
            "the log of another",
            |dir, other| {
                let log = file(&other.join("wal"), ".wal");
                fs::copy(log, file(&dir.join("wal"), ".wal")).unwrap();
            },
            in_log,
        ),
        (
            "another version of the log",
            |dir, _| {
                let log = file(&dir.join("wal"), ".wal");
                let mut bytes = fs::read(&log).unwrap();
                bytes[6] = 99;
                let len = u32::from_le_bytes(bytes[48..52].try_into().unwrap()) as usize;
                let sum = crc32(&[&bytes[..60], &bytes[64..64 + len]].concat());
                bytes[60..64].copy_from_slice(&sum.to_le_bytes());
                fs::write(log, bytes).unwrap();
            },
            version,
        ),
        (
            "another version of the data",
            |dir, _| {
                let control = file(dir, "control");
                let mut bytes = fs::read(&control).unwrap();
                for slot in bytes.as_chunks_mut::<4096>().0 {
                    slot[6] = 99;
                    let sum = crc32(&slot[..44]);
                    slot[44..48].copy_from_slice(&sum.to_le_bytes());
                }
                fs::write(control, bytes).unwrap();
            },
            version,
        ),
        (
            "no log",
            |dir, _| {
                fs::remove_file(file(&dir.join("wal"), ".wal")).unwrap();
            },
            in_data,
        ),
        (
            "damaged pages",
            |dir, _| {
                let data = file(dir, "data");
                let mut bytes = fs::read(&data).unwrap();
                // The first page tells which database it is.
                bytes[4096..].iter_mut().for_each(|byte| *byte ^= 1);
                fs::write(data, bytes).unwrap();
            },
            in_data,
        ),
    ];
    for (name, damage, check) in cases {
        let (folder, other) = (Folder::new("damage"), Folder::new("damage-other"));
        for folder in [&folder, &other] {
            let db = Db::open(&folder.0, Options::default()).unwrap();
            let space = db.create_namespace(b"secret").unwrap();
            space.put(b"secret", b"secret").unwrap();
            // Only one can have it open, and that is not an error of the disk.
            let twice = Db::open(&folder.0, Options::default()).unwrap_err();
            assert!(matches!(twice, Error::InUse), "{twice:?}");
            db.close().unwrap();
        }
        damage(&folder.0, &other.0);
        let opened = Db::open(&folder.0, Options::default());
        let e = match opened {
            Err(e) => e,
            Ok(db) => db.namespace(b"secret").unwrap_err(),
        };
        assert!(check(&e), "{name}: {e:?}");
        assert_eq!(e.source().is_some(), in_log(&e), "{name}");
        let shown = format!("{e} {e:?}");
        for hidden in ["secret", "115, 101"] {
            assert!(!shown.contains(hidden), "{shown}");
        }
    }
}

#[test]
fn a_path_that_cannot_be_used_is_not_told_as_in_use() {
    let folder = Folder::new("not-a-directory");
    fs::create_dir(&folder.0).unwrap();
    let path = folder.0.join("file");
    fs::write(&path, b"").unwrap();
    let e = Db::open(&path, Options::default()).unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
}

/// The message is right for both directories, and does not have the path.
#[cfg(unix)]
#[test]
fn a_directory_that_others_can_use_is_refused() {
    use std::os::unix::fs::PermissionsExt;
    let folder = Folder::new("not-private");
    Db::open(&folder.0, Options::default()).unwrap();
    for path in [folder.0.clone(), folder.0.join("wal")] {
        let set_mode = |mode| fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        for mode in [0o750, 0o705] {
            set_mode(mode);
            let e = Db::open(&folder.0, Options::default()).unwrap_err();
            let Error::Io(cause) = &e else {
                panic!("{e:?}");
            };
            assert_eq!(cause.kind(), std::io::ErrorKind::PermissionDenied);
            let expected = "a directory of the database is accessible to other users";
            assert_eq!(cause.to_string(), expected, "{mode:o}");
            let shown = format!("{e} {e:?}");
            assert!(!shown.contains("not-private"), "{shown}");
        }
        set_mode(0o700);
    }
    Db::open(&folder.0, Options::default()).unwrap();
}

/// An intact page with a change that the log never had is damage, and not a mistake of
/// this crate.
#[test]
fn a_page_from_after_the_end_of_the_log_is_damage() {
    let folder = Folder::new("impossible");
    let open = || Db::open(&folder.0, Options::default()).unwrap();
    let db = open();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"v").unwrap();
    db.close().unwrap();
    let data = file(&folder.0, "data");
    let good = fs::read(&data).unwrap();
    // Where the log ended, in the newest slot.
    let control = fs::read(file(&folder.0, "control")).unwrap();
    let number = |at: usize| u64::from_le_bytes(control[at..at + 8].try_into().unwrap());
    let newest = [0, 4096].into_iter().max_by_key(|slot| number(slot + 32));
    let end = number(newest.unwrap() + 24);

    let leaf = good.chunks(4096).rposition(|page| page[4] == 1).unwrap();
    for (lsn, is_possible) in [(end - 1, true), (end, false), (u64::MAX, false)] {
        let mut bytes = good.clone();
        let page = &mut bytes[leaf * 4096..][..4096];
        page[16..24].copy_from_slice(&lsn.to_le_bytes());
        let sum = crc32(&page[4..]);
        page[..4].copy_from_slice(&sum.to_le_bytes());
        fs::write(&data, bytes).unwrap();
        let db = open();
        let space = db.namespace(b"a").unwrap().unwrap();
        if is_possible {
            assert_eq!(space.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
            db.close().unwrap();
            continue;
        }
        let is_damage =
            |e: Error| matches!(e, Error::Corrupt { page, .. } if page == Some(leaf as u64));
        assert!(is_damage(space.get(b"k").unwrap_err()));
        assert!(is_damage(space.put(b"k", b"new").unwrap_err()));
        assert!(is_damage(db.verify_shared().unwrap_err()));
        // The rest of the database goes on.
        db.create_namespace(b"b").unwrap();
        db.remove_namespace(b"b").unwrap();
        db.close().unwrap();
    }
}
