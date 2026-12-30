//! A file of the log that was renamed is refused before the data, the control file or the
//! log changes, and the error tells its name.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use noether_storage::{Db, Error, Options};

const RIGHT: &str = "0000000000000001.wal";
const COPY: &str = "0000000000000001 - Copy.wal";
const UPPERCASE: &str = "0000000000000001.WAL";
/// macOS can create it on some disks.
const OF_MACOS: &str = "._0000000000000001.wal";

/// A directory that is removed at the end.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let path = path.join(format!("names-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        Folder(path)
    }

    fn open(&self) -> Result<Db, Error> {
        Db::open(&self.0, Options::default())
    }

    fn log(&self, name: &str) -> PathBuf {
        self.0.join("wal").join(name)
    }

    /// Every file, except those of the lock, which exist while a database is open.
    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let of = |dir: PathBuf| {
            fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
        };
        let files = of(self.0.clone()).chain(of(self.0.join("wal")));
        let files = files.filter(|path| path.is_file() && !path.ends_with("lock"));
        files
            .map(|path| (path.clone(), fs::read(path).unwrap()))
            .collect()
    }

    fn assert_refused(&self, name: &str) {
        let before = self.files();
        let error = self.open().map(drop).unwrap_err();
        assert!(
            matches!(error, Error::Corrupt { page: None, .. }),
            "{error}"
        );
        assert!(error.to_string().contains(&format!("{name:?}")), "{error}");
        assert!(self.files() == before, "{name}: a file changed");
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Without the refusal, it would open as an old state of the database, or as an empty one.
#[test]
fn a_renamed_log_is_refused_until_it_has_its_name_again() {
    for (name, closes) in [COPY, UPPERCASE].into_iter().zip([false, true]) {
        let folder = Folder::new("renamed");
        let db = folder.open().unwrap();
        let space = db.create_namespace(b"a").unwrap();
        space.put(b"k", b"confirmed").unwrap();
        match closes {
            true => db.close().unwrap(),
            // As in a crash.
            false => drop(db),
        }
        fs::rename(folder.log(RIGHT), folder.log(name)).unwrap();
        folder.assert_refused(name);
        fs::rename(folder.log(name), folder.log(RIGHT)).unwrap();
        let db = folder.open().unwrap();
        let value = db.namespace(b"a").unwrap().unwrap().get(b"k").unwrap();
        assert_eq!(value.unwrap(), b"confirmed");
    }
}

/// The creation of a database does not even start.
#[test]
fn a_directory_without_a_database_stays_without_one() {
    for name in [COPY, UPPERCASE] {
        for contents in [&b""[..], b"something"] {
            // An interrupted creation can leave the control file empty.
            for has_control in [false, true] {
                let folder = Folder::new("new");
                drop(folder.open().unwrap());
                fs::remove_file(folder.log(RIGHT)).unwrap();
                fs::remove_file(folder.0.join("data")).unwrap();
                fs::remove_file(folder.0.join("control")).unwrap();
                if has_control {
                    fs::write(folder.0.join("control"), b"").unwrap();
                }
                fs::write(folder.log(name), contents).unwrap();
                folder.assert_refused(name);
                assert!(!folder.0.join("data").exists());
                // The file was all that prevented it.
                fs::remove_file(folder.log(name)).unwrap();
                drop(folder.open().unwrap());
            }
        }
    }
}

/// It is not read, changed or removed, not even when the log removes its old files.
#[test]
fn a_file_of_macos_is_ignored() {
    // Being a directory, it could not be read as a file.
    for is_dir in [false, true] {
        let folder = Folder::new("macos");
        drop(folder.open().unwrap());
        let ignored = folder.log(OF_MACOS);
        match is_dir {
            true => fs::create_dir(&ignored).unwrap(),
            false => fs::write(&ignored, b"something").unwrap(),
        }
        for n in 0..3u8 {
            let db = Db::open(&folder.0, Options::default().with_max_log_size(1 << 20)).unwrap();
            let space = match n {
                0 => db.create_namespace(b"a").unwrap(),
                _ => db.namespace(b"a").unwrap().unwrap(),
            };
            for key in 0..20u8 {
                space.put(&[n, key], &[n; 40_000]).unwrap();
            }
            db.checkpoint().unwrap();
            assert_eq!(space.get(&[0, 0]).unwrap().unwrap(), [0; 40_000]);
        }
        // The real one was removed, and this one stays.
        assert!(!folder.log(RIGHT).exists());
        match is_dir {
            true => assert!(ignored.is_dir()),
            false => assert_eq!(fs::read(&ignored).unwrap(), b"something"),
        }
    }
}

/// It does not stand for the log that is missing. No checkpoint ended, so only the log had
/// what was confirmed, and a new one in its place would hide the loss.
#[test]
fn a_file_of_macos_does_not_replace_a_lost_log() {
    let folder = Folder::new("lost");
    let db = folder.open().unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"confirmed").unwrap();
    drop(db);
    fs::rename(folder.log(RIGHT), folder.log(OF_MACOS)).unwrap();
    let before = folder.files();
    let error = folder.open().map(drop).unwrap_err().to_string();
    assert!(error.contains("the log is missing"), "{error}");
    assert!(folder.files() == before);
}

/// Nor does it seem to be what is left of an older database.
#[test]
fn a_file_of_macos_does_not_prevent_a_new_database() {
    let folder = Folder::new("macos-new");
    fs::create_dir(&folder.0).unwrap();
    fs::create_dir(folder.0.join("wal")).unwrap();
    #[cfg(unix)]
    for dir in [folder.0.clone(), folder.0.join("wal")] {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(folder.log(OF_MACOS), b"something").unwrap();
    let db = folder.open().unwrap();
    db.create_namespace(b"a").unwrap();
    db.close().unwrap();
    assert!(folder.open().unwrap().namespace(b"a").unwrap().is_some());
    assert_eq!(fs::read(folder.log(OF_MACOS)).unwrap(), b"something");
}
