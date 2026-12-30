//! The command that checks a database.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use common::*;
use noether_server::protocol::{Request, Response};
use noether_server::{create_namespace, create_user, grant, set_quota};
use noether_storage::{Db, PAGE_SIZE};

const NO_DATABASE: &str = "there is no database in this directory";
const NOT_CHECKED: &str = "not checked: whether all the files are there and from the same copy";

/// Its exit code, and all that it wrote.
fn verify(dir: &Path) -> (i32, String) {
    let output = program(&["verify"], dir).output().unwrap();
    let shown = text(&output);
    assert!(!shown.contains("panicked"), "{shown}");
    // Keys and values are of the users.
    assert!(!shown.contains("private"), "{shown}");
    (output.status.code().unwrap(), shown)
}

/// Every file and directory, with the contents. The locks cannot be read while they are
/// taken, and have nothing.
fn files(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut all = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all.extend(files(&path));
            all.insert(path, None);
        } else {
            let is_lock = path.file_name().unwrap() == "lock";
            let contents = (!is_lock).then(|| fs::read(&path).unwrap());
            all.insert(path, contents);
        }
    }
    all
}

/// Copies what the documentation says: everything but the locks.
fn copy(from: &Path) -> Folder {
    let to = Folder::new();
    for dir in [to.0.clone(), to.0.join("wal")] {
        fs::create_dir(&dir).unwrap();
        #[cfg(unix)]
        set_mode(&dir, 0o700);
    }
    for (path, contents) in files(from) {
        if let Some(contents) = contents {
            let path = to.0.join(path.strip_prefix(from).unwrap());
            fs::write(path, contents).unwrap();
        }
    }
    to
}

/// `app` has 1200 keys, some with pages of their own, and `two` has a quota and 3 keys.
fn fill(db: &Db) {
    create_user(db, USER, PASSWORD).unwrap();
    for name in [&b"app"[..], b"two", b"empty"] {
        create_namespace(db, name).unwrap();
    }
    grant(db, USER, b"app", BOTH).unwrap();
    set_quota(db, b"two", Some(20)).unwrap();
    let (app, two) = (db.namespace(b"app"), db.namespace(b"two"));
    let (app, two) = (app.unwrap().unwrap(), two.unwrap().unwrap());
    let mut last = None;
    for n in 0..1200 {
        let len = if n % 100 == 0 { 9000 } else { 20 };
        let value = "private".repeat(len / 7);
        let key = format!("private-{n:04}");
        last = Some(app.start_put(key.as_bytes(), value.as_bytes()).unwrap());
    }
    last.unwrap().wait().unwrap();
    for key in [b"private-a", b"private-b", b"private-c"] {
        two.put(key, b"private").unwrap();
    }
}

fn closed() -> Folder {
    let folder = Folder::new();
    let db = folder.open();
    fill(&db);
    db.close().unwrap();
    folder
}

/// As a crash leaves it: everything is still in the log.
fn crashed() -> Folder {
    let folder = Folder::new();
    let db = folder.open();
    fill(&db);
    drop(db);
    folder
}

fn last_segment(dir: &Path) -> PathBuf {
    let all = files(&dir.join("wal")).into_iter();
    let mut logs = all.filter(|(_, contents)| contents.as_ref().is_some_and(|c| !c.is_empty()));
    logs.next_back().unwrap().0
}

const CONTENTS: &str = "\
namespace \"app\": keys: 1200
namespace \"empty\": keys: 0
namespace \"two\": keys: 3
users: 1; changes of users and access: 3
";

#[test]
fn a_right_database_and_its_copy_are_accepted() {
    let folder = closed();
    let copied = copy(&folder.0);
    for dir in [&folder.0, &copied.0, &copied.0] {
        let (code, shown) = verify(dir);
        assert_eq!(code, 0, "{shown}");
        assert!(shown.contains(CONTENTS), "{shown}");
        assert!(
            shown.contains("no damage found in the pages in use\n"),
            "{shown}"
        );
        for note in ["changes the files", NOT_CHECKED, "a copy is recent"] {
            assert!(shown.contains(note), "{shown}");
        }
        assert!(!shown.contains("were cut") && !shown.contains("nothing uses"));
    }
    // It is closed again, so nothing is left for the next opening to do.
    let control = fs::read(copied.0.join("control")).unwrap();
    let slots = [0, PAGE_SIZE].map(|start| &control[start..start + 48]);
    let newest = slots
        .iter()
        .max_by_key(|slot| slot[32..40].iter().rev().collect::<Vec<_>>());
    assert_eq!(newest.unwrap()[40], 1);
    let db = copied.open();
    assert!(db.discarded().is_none());
    let app = db.namespace(b"app").unwrap().unwrap();
    assert!(app.get(b"private-1199").unwrap().is_some());
}

#[test]
fn a_directory_without_a_database_stays_as_it_is() {
    let folder = Folder::new();
    let (code, shown) = verify(&folder.0);
    assert!(code == 1 && shown.contains(NO_DATABASE), "{shown}");
    assert!(!folder.0.exists(), "it was created");

    let parts = |parts: &[&str]| {
        let folder = Folder::new();
        let all = closed();
        fs::create_dir(&folder.0).unwrap();
        #[cfg(unix)]
        set_mode(&folder.0, 0o700);
        for part in parts {
            match *part {
                "wal" => {
                    let copied = copy(&all.0);
                    fs::rename(copied.0.join("wal"), folder.0.join("wal")).unwrap();
                }
                "empty wal" => fs::create_dir(folder.0.join("wal")).unwrap(),
                "empty log" => fs::write(folder.0.join("wal/0000000000000001.wal"), b"").unwrap(),
                "empty control" => fs::write(folder.0.join("control"), b"").unwrap(),
                "empty data" => fs::write(folder.0.join("data"), b"").unwrap(),
                "other control" => fs::write(folder.0.join("control"), [7; 5000]).unwrap(),
                "other file" => fs::write(folder.0.join("notes"), b"x").unwrap(),
                part => drop(fs::copy(all.0.join(part), folder.0.join(part)).unwrap()),
            }
        }
        folder
    };
    for all in [
        &[][..],
        &["other file"],
        // Copies that were interrupted, or that forgot something.
        &["data", "wal"],
        &["control", "data"],
        &["control", "wal"],
        &["control", "data", "empty wal"],
        &["control", "data", "empty wal", "empty log"],
        &["empty control", "data", "wal"],
        // These would be taken for a creation that was interrupted, and start over.
        &["other control", "empty data", "empty wal"],
        &["other control", "empty data", "empty wal", "empty log"],
    ] {
        let folder = parts(all);
        let before = files(&folder.0);
        let (code, shown) = verify(&folder.0);
        assert!(code == 1 && shown.contains(NO_DATABASE), "{all:?}: {shown}");
        assert!(!shown.contains("changes the files"), "{all:?}: {shown}");
        assert!(files(&folder.0) == before, "{all:?} was changed");
    }
    // Neither does a file.
    let file = parts(&["other file"]);
    assert_eq!(verify(&file.0.join("notes")).0, 1);
    assert_eq!(files(&file.0).len(), 1);
}

/// An empty database is one too.
#[test]
fn a_database_without_users_or_namespaces_is_accepted() {
    let folder = Folder::new();
    let db = folder.open();
    create_namespace(&db, b"app").unwrap();
    noether_server::remove_namespace(&db, b"app").unwrap();
    db.close().unwrap();
    let (code, shown) = verify(&folder.0);
    assert!(
        code == 0 && shown.contains("no namespace yet\nusers: 0;"),
        "{shown}"
    );
}

#[test]
fn what_a_crash_left_is_recovered() {
    let folder = crashed();
    let copied = copy(&folder.0);
    for dir in [&folder.0, &copied.0] {
        let (code, shown) = verify(dir);
        assert!(code == 0 && shown.contains(CONTENTS), "{shown}");
    }
}

#[test]
fn a_program_that_was_killed_leaves_a_right_database() {
    let folder = closed();
    let (mut child, address) = run_program(&["--port", "0"], &folder.0).unwrap();
    let mut client = connect_to(&address);
    client.log_in();
    for n in 0..50 {
        let key = format!("private-new-{n}");
        let put = Request::Put {
            namespace: b"app",
            key: key.as_bytes(),
            value: b"private",
        };
        client.ask(put, Response::Done);
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let (code, shown) = verify(&folder.0);
    assert_eq!(code, 0, "{shown}");
    assert!(shown.contains("\"app\": keys: 1250\n"), "{shown}");
}

#[test]
fn an_incomplete_end_of_the_log_has_its_own_code() {
    let folder = crashed();
    let log = last_segment(&folder.0);
    let bytes = fs::read(&log).unwrap();
    // The last write is lost.
    fs::write(&log, &bytes[..bytes.len() - PAGE_SIZE / 2]).unwrap();
    let (code, shown) = verify(&folder.0);
    assert_eq!(code, 2, "{shown}");
    assert!(shown.contains("bytes were cut"), "{shown}");
    assert!(
        shown.contains("damage to the last confirmed one"),
        "{shown}"
    );
    assert!(shown.contains("\"two\": keys: 2\n"), "{shown}");
    assert!(!shown.contains("in the pages in use\n"), "{shown}");
    // As it said, only once.
    assert_eq!(verify(&folder.0).0, 0);

    // In a database that was closed, that is never what a crash left.
    let folder = closed();
    let log = last_segment(&folder.0);
    let bytes = fs::read(&log).unwrap();
    fs::write(&log, &bytes[..bytes.len() - PAGE_SIZE / 2]).unwrap();
    let (code, shown) = verify(&folder.0);
    assert!(code == 1 && shown.contains("data corrupted"), "{shown}");
}

/// Damage in any page in use, also where no other command looks.
#[test]
fn damage_is_found_and_nothing_else_is_said() {
    let folder = closed();
    let data = fs::read(folder.0.join("data")).unwrap();
    let pages = data.len() / PAGE_SIZE;
    let used = |page: &usize| {
        data[page * PAGE_SIZE..][..PAGE_SIZE]
            .iter()
            .any(|b| *b != 0)
    };
    let mut found = 0;
    // Nothing else reads the first ones, which say which pages are in use.
    let others = (3..pages).filter(used).step_by(7);
    for page in (0..3).chain(others) {
        let copied = copy(&folder.0);
        let mut bytes = data.clone();
        bytes[page * PAGE_SIZE + 2000] ^= 1;
        fs::write(copied.0.join("data"), &bytes).unwrap();
        let (code, shown) = verify(&copied.0);
        // A page that was used once and is free now can have anything.
        if code == 0 && page >= 3 {
            continue;
        }
        found += 1;
        assert!(
            code == 1 && shown.contains("data corrupted at page"),
            "{shown}"
        );
        assert!(
            !shown.contains("no damage") && !shown.contains("keys:"),
            "{shown}"
        );
        // It was opened, so it changed, even though it was refused.
        assert!(shown.contains("changes the files, even if"), "{shown}");
        assert!(
            files(&copied.0)[&copied.0.join("control")]
                != files(&folder.0)[&folder.0.join("control")]
        );
        // Seeing it does not hide it.
        assert_eq!(verify(&copied.0).0, 1);
    }
    assert!(found > 3);
    // A copy that ended early.
    let copied = copy(&folder.0);
    fs::write(copied.0.join("data"), &data[..data.len() / 2]).unwrap();
    let (code, shown) = verify(&copied.0);
    assert_eq!(code, 1, "{shown}");
}

/// Only opening the database shows that one of the files of the log is missing, so the lock
/// files are created. Nothing else is, and no other file changes.
///
/// **A limit:** after a crash, nothing shows that the last one is missing.
#[test]
fn a_log_with_a_part_missing_is_refused_unless_it_is_the_last() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/format/crashed");
    let segments = fs::read_dir(example.join("wal")).unwrap();
    let mut segments: Vec<_> = segments.map(|entry| entry.unwrap().file_name()).collect();
    segments.sort();
    for missing in &segments {
        let folder = copy(&example);
        fs::remove_file(folder.0.join("wal").join(missing)).unwrap();
        let before = files(&folder.0);
        let (code, shown) = verify(&folder.0);
        if missing == segments.last().unwrap() {
            assert!(code == 0 && shown.contains(NOT_CHECKED), "{shown}");
            continue;
        }
        assert_eq!(code, 1, "{missing:?}: {shown}");
        let mut after = files(&folder.0);
        after.retain(|path, _| path.file_name().unwrap() != "lock");
        assert!(after == before, "{missing:?}: changed");
    }
}

/// **A limit:** after a crash, a log that was cut exactly where a batch of writes begins
/// looks like one that ended there.
#[test]
fn a_log_cut_between_two_batches_is_not_noticed_and_the_command_says_so() {
    let folder = crashed();
    let last = last_segment(&folder.0);
    let last = last.strip_prefix(&folder.0).unwrap();
    let whole = fs::read(folder.0.join(last)).unwrap();
    let mut lost = 0;
    // The last writes of `two` were made one at a time, so each has a batch.
    for at in (0..whole.len()).step_by(PAGE_SIZE).rev().take(12) {
        let copied = copy(&folder.0);
        fs::write(copied.0.join(last), &whole[..at]).unwrap();
        let (code, shown) = verify(&copied.0);
        if code == 0 && !shown.contains(CONTENTS) {
            lost += 1;
            assert!(shown.contains(NOT_CHECKED), "{shown}");
        }
    }
    assert!(lost > 0);
}

/// **A limit:** the same, for an old page in a newer data file.
#[test]
fn an_old_page_is_not_noticed_and_the_command_says_so() {
    let folder = closed();
    let old = fs::read(folder.0.join("data")).unwrap();
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    app.put(b"private-0001", b"newer").unwrap();
    drop(app);
    db.close().unwrap();
    let new = fs::read(folder.0.join("data")).unwrap();
    let mut lost = 0;
    for start in (0..old.len()).step_by(PAGE_SIZE) {
        let page = start..start + PAGE_SIZE;
        if old[page.clone()] == new[page.clone()] {
            continue;
        }
        let copied = copy(&folder.0);
        let mut mixed = new.clone();
        mixed[page.clone()].copy_from_slice(&old[page]);
        fs::write(copied.0.join("data"), mixed).unwrap();
        let (code, shown) = verify(&copied.0);
        if code == 0 {
            let db = copied.open();
            let app = db.namespace(b"app").unwrap().unwrap();
            lost += usize::from(app.get(b"private-0001").unwrap().unwrap() != b"newer");
            assert!(shown.contains(NOT_CHECKED), "{shown}");
        }
    }
    assert!(lost > 0);
}

/// Windows gives such names to copies. The database could open without what is in them.
#[test]
fn a_file_of_the_log_with_another_name_is_refused_without_changes() {
    let original = crashed();
    let last = last_segment(&original.0);
    let digits = last.file_stem().unwrap().to_str().unwrap();
    for name in [
        format!("{digits} - Copy.wal"),
        format!("{digits} (1).wal"),
        format!("0{digits}.wal"),
        "1.wal".into(),
        "0000000000000000.wal".into(),
        "000000000000000A.wal".into(),
        "000000000000000g.wal".into(),
        "00000000000000ff.WAL".into(),
        ".wal".into(),
        format!("._{digits} - Copy.wal"),
        format!("._{digits}.WAL"),
        "._1.wal".into(),
    ] {
        // In place of the right one, and beside it.
        for beside in [false, true] {
            let copied = copy(&original.0);
            let log = copied.0.join("wal");
            let right = log.join(last.file_name().unwrap());
            if beside {
                fs::copy(&right, log.join(&name)).unwrap();
            } else {
                fs::rename(&right, log.join(&name)).unwrap();
            }
            let before = files(&copied.0);
            let (code, shown) = verify(&copied.0);
            let expected = format!("{:?} does not have the name", Path::new("wal").join(&name));
            assert!(code == 1 && shown.contains(&expected), "{shown}");
            assert!(!shown.contains("changes the files"), "{shown}");
            assert!(
                files(&copied.0) == before,
                "{name} beside {beside}: changed"
            );
        }
    }
}

/// macOS can create it on some disks. Being a directory, it could not be read as a file.
#[test]
fn a_file_of_macos_in_the_log_is_ignored() {
    let copied = copy(&crashed().0);
    let log = copied.0.join("wal");
    let name = |path: &Path| format!("._{}", path.file_name().unwrap().to_str().unwrap());
    let last = last_segment(&copied.0);
    fs::create_dir(log.join(name(&last))).unwrap();
    let (code, shown) = verify(&copied.0);
    assert_eq!(code, 0, "{shown}");
    assert!(log.join(name(&last)).is_dir());
    // Alone, it is not a log.
    fs::remove_file(&last).unwrap();
    fs::remove_dir(log.join(name(&last))).unwrap();
    fs::write(log.join(name(&last)), b"something").unwrap();
    let before = files(&copied.0);
    let (code, shown) = verify(&copied.0);
    assert!(code == 1 && shown.contains("no database"), "{shown}");
    assert!(files(&copied.0) == before);
}

/// Refused before anything is opened: neither the directory nor what the links point to
/// changes, and no lock is created.
fn assert_link_is_refused(dir: &Path, original: &Path, name: &str) {
    let before = (files(dir), files(original));
    let (code, shown) = verify(dir);
    assert!(code == 1 && shown.contains("link, and checking"), "{shown}");
    assert!(shown.contains(&format!("{:?}", Path::new(name))), "{shown}");
    assert!(!shown.contains("changes the files"), "{shown}");
    assert!(
        (files(dir), files(original)) == before,
        "{name} was changed"
    );
}

/// Only the directory of the log can be one without special permissions.
#[cfg(windows)]
fn link(original: &Path, link: &Path) {
    let mut command = std::process::Command::new("cmd");
    // It takes a forward slash for the start of an option.
    let [link, original] = [link, original].map(|path| path.components().collect::<PathBuf>());
    let command = command.args(["/c", "mklink", "/J"]).arg(link).arg(original);
    assert!(command.output().unwrap().status.success());
}

#[cfg(unix)]
fn link(original: &Path, link: &Path) {
    std::os::unix::fs::symlink(original, link).unwrap();
}

/// As in a copy that kept the link of a log on another disk.
#[test]
fn a_log_that_is_a_link_is_refused() {
    // Opening this one would change its log.
    let original = crashed();
    let copied = copy(&original.0);
    let log = copied.0.join("wal");
    fs::remove_dir_all(&log).unwrap();
    link(&original.0.join("wal"), &log);
    assert_link_is_refused(&copied.0, &original.0, "wal");

    // The directory that is given can be a link.
    let linked = Folder::new();
    let whole = copy(&original.0);
    link(&whole.0, &linked.0);
    let (code, shown) = verify(&linked.0);
    #[cfg(unix)]
    fs::remove_file(&linked.0).unwrap();
    #[cfg(windows)]
    fs::remove_dir(&linked.0).unwrap();
    assert_eq!(code, 0, "{shown}");
    assert!(whole.0.join("control").exists());
}

#[cfg(unix)]
#[test]
fn any_file_that_is_a_link_is_refused() {
    use std::process::Command;

    let original = crashed();
    let last = last_segment(&original.0);
    let last = last.strip_prefix(&original.0).unwrap().to_str().unwrap();
    for name in ["lock", "wal/lock"] {
        fs::write(original.0.join(name), b"").unwrap();
    }
    for name in ["control", "data", "lock", "wal/lock", last] {
        for hard in [false, true] {
            let copied = copy(&original.0);
            let (from, to) = (original.0.join(name), copied.0.join(name));
            let _ = fs::remove_file(&to);
            match hard {
                true => fs::hard_link(&from, &to).unwrap(),
                false => link(&from, &to),
            }
            assert_link_is_refused(&copied.0, &original.0, name);
        }
    }

    // The command of the documentation copies the contents, even from links.
    let linked = copy(&original.0);
    fs::remove_dir_all(linked.0.join("wal")).unwrap();
    link(&original.0.join("wal"), &linked.0.join("wal"));
    fs::remove_file(linked.0.join("data")).unwrap();
    fs::hard_link(original.0.join("data"), linked.0.join("data")).unwrap();
    let copied = Folder::new();
    let command = Command::new("cp")
        .arg("-RpL")
        .args([&linked.0, &copied.0])
        .status();
    assert!(command.unwrap().success());
    let before = files(&original.0);
    let (code, shown) = verify(&copied.0);
    assert_eq!(code, 0, "{shown}");
    assert!(files(&original.0) == before);
}

/// Files of two moments do not go together.
#[test]
fn an_older_control_file_or_log_is_refused() {
    let folder = closed();
    let old = copy(&folder.0);
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    for n in 0..500_u32 {
        app.put(&n.to_be_bytes(), &[7; 500]).unwrap();
    }
    drop(app);
    db.close().unwrap();
    for part in ["control", "wal"] {
        let mixed = copy(&folder.0);
        if part == "wal" {
            fs::remove_dir_all(mixed.0.join("wal")).unwrap();
            fs::rename(copy(&old.0).0.join("wal"), mixed.0.join("wal")).unwrap();
        } else {
            fs::copy(old.0.join(part), mixed.0.join(part)).unwrap();
        }
        let (code, shown) = verify(&mixed.0);
        assert_eq!(code, 1, "{part}: {shown}");
    }
}

/// **A limit:** the older data file is accepted with the rest from a database that was closed
/// later, without what is newer. So the command can never say that everything was checked.
#[test]
fn an_older_data_file_is_not_noticed_and_the_command_says_so() {
    let folder = closed();
    let old = copy(&folder.0);
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    app.put(b"newer", b"").unwrap();
    drop(app);
    db.close().unwrap();
    let mixed = copy(&folder.0);
    fs::copy(old.0.join("data"), mixed.0.join("data")).unwrap();
    let (code, shown) = verify(&mixed.0);
    assert_eq!(code, 0, "{shown}");
    assert!(shown.contains(NOT_CHECKED), "{shown}");
}

#[test]
fn a_database_in_use_is_refused() {
    let folder = Folder::new();
    let db = folder.open();
    fill(&db);
    let before = files(&folder.0);
    let (code, shown) = verify(&folder.0);
    assert!(
        code == 1 && shown.contains("another program is using"),
        "{shown}"
    );
    assert!(files(&folder.0) == before);
    db.close().unwrap();
    assert_eq!(verify(&folder.0).0, 0);
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 * (crc & 1))
        })
    })
}

#[test]
fn a_newer_version_is_refused_and_stays_the_same() {
    let folder = closed();
    let control = folder.0.join("control");
    let mut bytes = fs::read(&control).unwrap();
    for start in [0, PAGE_SIZE] {
        let copy = &mut bytes[start..start + 48];
        copy[6] += 1;
        let crc = crc32(&copy[..44]);
        copy[44..].copy_from_slice(&crc.to_le_bytes());
    }
    fs::write(&control, &bytes).unwrap();
    let before = files(&folder.0);
    let (code, shown) = verify(&folder.0);
    assert!(
        code == 1 && shown.contains("unsupported data format version"),
        "{shown}"
    );
    assert!(files(&folder.0) == before);

    // Only the server knows the versions of its records.
    let folder = closed();
    let db = folder.open();
    let changes = db.namespace(b"\0access").unwrap().unwrap();
    let all = changes.range_scan(std::ops::Bound::Unbounded, std::ops::Bound::Unbounded, 1, 9);
    let (key, mut value) = all.unwrap().items.remove(0);
    value[0] = 99;
    changes.put(&key, &value).unwrap();
    drop(changes);
    db.close().unwrap();
    let (code, shown) = verify(&folder.0);
    assert!(code == 1 && !shown.contains("no damage"), "{shown}");
}

/// The interrupted removal of a namespace is not damage.
#[test]
fn pages_that_are_still_being_freed_are_not_damage() {
    let folder = closed();
    let db = folder.open();
    noether_server::remove_namespace(&db, b"app").unwrap();
    drop(db);
    let (code, shown) = verify(&folder.0);
    assert_eq!(code, 0, "{shown}");
    assert!(
        !shown.contains("\"app\"") && !shown.contains("nothing uses"),
        "{shown}"
    );
}
