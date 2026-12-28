//! The format on disk is frozen.
//!
//! `tests/format/` has two small databases written by version 1 of every format:
//! `closed`, and `crashed`, whose program ended without closing it. They must always
//! open, with the same contents. **Never write them again to make a test pass**: a new
//! format needs a new version number, and new examples next to these.
//!
//! `closed-2` and `crashed-2` go on from `closed`, with version 2 of the record of a
//! user. `ana` still has version 1, and in `crashed-2` a new password was interrupted.
//!
//! There is also a reader that knows only version 1 and accepts nothing else, besides
//! version 2 of the record of a user. It reads the examples and a new database, so
//! writing something different is noticed too, even if this version can read both. The
//! passwords here are only for tests.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use noether_server::protocol::{ErrorCode, Response};
use noether_server::{
    Action, Rights, Settings, UserError, create_namespace, create_user, grant, list_changes,
    list_namespaces, list_users, remove_namespace, remove_user, revoke, set_password,
};
use noether_storage::{Db, Error, Options};

const PAGE: usize = 4096;
const NEW_PASSWORD: &str = "better horse battery";
const STRANGE: &[u8] = b"a\n\xff";
const CHANGES: &[u8] = b"\0access";
const COUNT: &[u8] = b"\0access-count";
const READ: Rights = Rights {
    read: true,
    write: false,
};
const WRITE: Rights = Rights {
    read: false,
    write: true,
};

type Tree = BTreeMap<Vec<u8>, Vec<u8>>;

// What the examples have.

fn value(seed: usize, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 7 + i / 251 + seed) as u8).collect()
}

/// In `app`, before the crash.
fn app() -> Tree {
    let small = (0..20).map(|n| (format!("key{n:02}").into_bytes(), value(n, 700)));
    let mut tree: Tree = small.collect();
    tree.remove(&b"key05"[..]);
    tree.insert(b"key06".into(), b"replaced".into());
    tree.insert(b"empty".into(), Vec::new());
    tree.insert(b"one page".into(), value(1, 1500));
    tree.insert(b"six pages".into(), value(2, 20_000));
    tree.insert(vec![0xfe; 512], b"the longest key".into());
    tree
}

fn two() -> Tree {
    [(b"a".into(), value(3, 5000)), (b"b".into(), b"2".into())].into()
}

/// In `app`, after what was only in the log.
fn app_later() -> Tree {
    let mut tree = app();
    tree.remove(&b"key07"[..]);
    tree.remove(&b"six pages"[..]);
    tree.insert(b"key08".into(), b"changed later".into());
    tree.insert(b"late".into(), value(4, 9000));
    tree
}

fn open(dir: &Path) -> Db {
    // Small, so that a new database does not keep much of the log.
    let mut options = Options::default();
    options.max_log_size = 1 << 20;
    Db::open(dir, options).unwrap()
}

/// Writes what `closed` has.
fn write_closed(dir: &Path) {
    let db = open(dir);
    create_user(&db, "ana", PASSWORD).unwrap();
    create_user(&db, "bia", PASSWORD).unwrap();
    create_user(&db, "cai", PASSWORD).unwrap();
    for name in [&b"app"[..], b"two", b"gone", b"old", STRANGE] {
        create_namespace(&db, name).unwrap();
    }
    assert!(grant(&db, "ana", b"app", BOTH).unwrap());
    assert!(grant(&db, "bia", b"app", READ).unwrap());
    assert!(grant(&db, "bia", b"two", BOTH).unwrap());
    assert!(revoke(&db, "bia", b"two", WRITE).unwrap());
    assert!(grant(&db, "ana", b"gone", BOTH).unwrap());
    assert!(grant(&db, "cai", b"app", BOTH).unwrap());
    set_password(&db, "bia", NEW_PASSWORD).unwrap();
    remove_user(&db, "cai").unwrap();
    let space = |name| db.namespace(name).unwrap().unwrap();
    for name in [&b"gone"[..], b"old"] {
        space(name).put(b"large", &value(5, 9000)).unwrap();
        space(name).put(b"small", b"x").unwrap();
    }
    space(b"gone").set_quota(Some(9)).unwrap();
    space(b"app").put(b"key05", b"removed").unwrap();
    space(b"app").put(b"key06", &value(6, 3000)).unwrap();
    for (key, value) in app() {
        space(b"app").put(&key, &value).unwrap();
    }
    space(b"app").delete(b"key05").unwrap();
    space(b"two").put(b"a", &value(3, 5000)).unwrap();
    space(b"two").set_quota(Some(30)).unwrap();
    space(b"two").put(b"b", b"2").unwrap();
    remove_namespace(&db, b"gone").unwrap();
    db.close().unwrap();
    finish_freeing(dir);
}

/// Closes only after the pages of removed namespaces are free, so that the contents are
/// always the same.
fn finish_freeing(dir: &Path) {
    let begin = Instant::now();
    while !Dump::read(dir).removed.is_empty() {
        assert!(begin.elapsed() < PATIENCE);
        let db = open(dir);
        thread::sleep(Duration::from_millis(50));
        db.close().unwrap();
    }
}

/// Goes on from `closed`, and ends like a crash: with no checkpoint.
fn write_crashed(dir: &Path) {
    let db = open(dir);
    let app = db.namespace(b"app").unwrap().unwrap();
    app.delete(b"key07").unwrap();
    app.delete(b"six pages").unwrap();
    app.put(b"key08", b"changed later").unwrap();
    app.put(b"late", &value(4, 9000)).unwrap();
    let two = db.namespace(b"two").unwrap().unwrap();
    two.set_quota(Some(4)).unwrap();
    assert!(revoke(&db, "ana", b"app", WRITE).unwrap());
    remove_namespace(&db, b"old").unwrap();
    drop((app, two));
    drop(db);
}

/// Goes on from `closed`, which has only version 1.
fn write_closed_2(dir: &Path) {
    let db = open(dir);
    set_password(&db, "bia", PASSWORD).unwrap();
    create_user(&db, "dan", NEW_PASSWORD).unwrap();
    assert!(grant(&db, "dan", b"app", READ).unwrap());
    db.close().unwrap();
}

/// Goes on from `closed-2`, and ends like a crash between the record of a new password
/// and the password.
fn write_crashed_2(dir: &Path) {
    let db = open(dir);
    let users = db.namespace(INTERNAL).unwrap().unwrap();
    let before = users.get(b"dan").unwrap().unwrap();
    set_password(&db, "dan", PASSWORD).unwrap();
    users.put(b"dan", &before).unwrap();
    drop(users);
    drop(db);
}

/// Only for a new version of the format, into an empty directory:
/// `NOETHER_EXAMPLES=<directory> cargo test --test format -- --ignored`
#[test]
#[ignore = "writes new examples"]
fn write_examples() {
    let to = PathBuf::from(std::env::var_os("NOETHER_EXAMPLES").expect("no directory given"));
    let (closed, crashed) = (example("closed"), Folder::new());
    write_closed_2(&closed.0);
    copy(&closed.0, &crashed.0);
    write_crashed_2(&crashed.0);
    for (from, name) in [(&closed, "closed-2"), (&crashed, "crashed-2")] {
        assert!(!to.join(name).exists(), "there is already an example");
        copy(&from.0, &to.join(name));
    }
}

// Directories.

/// Files of a database, without the one that is only a lock.
fn files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut all = Vec::new();
    for part in ["", "wal"] {
        for entry in fs::read_dir(dir.join(part)).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if name != "lock" && entry.path().is_file() {
                let name = Path::new(part).join(name).to_str().unwrap().to_owned();
                all.push((name, fs::read(entry.path()).unwrap()));
            }
        }
    }
    all.sort();
    all
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to.join("wal")).unwrap();
    #[cfg(unix)]
    for dir in [to, &to.join("wal")] {
        set_mode(dir, 0o700);
    }
    for (name, bytes) in files(from) {
        fs::write(to.join(name), bytes).unwrap();
    }
}

/// A copy, because opening a database writes to it.
fn example(name: &str) -> Folder {
    let folder = Folder::new();
    let from = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/format");
    copy(&from.join(name), &folder.0);
    folder
}

// A reader of version 1, which shares nothing with the real one.

fn number(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .rev()
        .fold(0, |n, byte| n << 8 | u64::from(*byte))
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 * (crc & 1))
        })
    })
}

fn is_zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|byte| *byte == 0)
}

fn take<'a>(rest: &mut &'a [u8], len: usize) -> &'a [u8] {
    let (bytes, tail) = rest.split_at(len);
    *rest = tail;
    bytes
}

struct Control {
    database: Vec<u8>,
    redo: u64,
    clean: bool,
}

fn read_control(file: &[u8]) -> Control {
    assert_eq!(file.len(), 2 * PAGE);
    let newest = file.chunks(PAGE).max_by_key(|slot| {
        assert_eq!(slot[..8], *b"NTRCTL\x01\0");
        assert!(slot[40] < 2 && is_zero(&slot[41..44]) && is_zero(&slot[48..]));
        assert_eq!(number(&slot[44..48]), crc32(&slot[..44]).into());
        number(&slot[32..40])
    });
    let newest = newest.unwrap();
    Control {
        database: newest[8..24].into(),
        redo: number(&newest[24..32]),
        clean: newest[40] == 1,
    }
}

/// How many whole pages and how many parts of pages are in the log from the redo point
/// on. The rest is only checked.
fn read_log(files: &[(String, Vec<u8>)], control: &Control) -> [usize; 2] {
    let mut kinds = [0; 2];
    let mut next = None;
    let segments = files.iter().filter(|(name, _)| name.starts_with("wal"));
    for (name, file) in segments {
        let segment = name[4..].strip_suffix(".wal").unwrap();
        let segment = u64::from_str_radix(segment, 16).unwrap();
        let mut at = 0;
        while at < file.len() {
            let header = &file[at..at + 64];
            assert_eq!(header[..8], *b"NTRWAL\x01\0");
            assert_eq!(header[8..24], control.database);
            assert_eq!(number(&header[24..32]), segment);
            let place = (number(&header[32..40]), number(&header[40..48]));
            assert_eq!(place, next.unwrap_or(place));
            let end = at + 64 + number(&header[48..52]) as usize;
            let records = number(&header[52..56]);
            assert!(is_zero(&header[56..60]));
            let whole = [&header[..60], &file[at + 64..end]].concat();
            assert_eq!(number(&header[60..64]), crc32(&whole).into());
            let mut rest = &file[at + 64..end];
            for lsn in place.1..place.1 + records {
                let len = number(take(&mut rest, 4)) as usize;
                let found = read_record(take(&mut rest, len));
                if lsn >= control.redo {
                    kinds = [kinds[0] + found[0], kinds[1] + found[1]];
                }
            }
            assert!(rest.is_empty());
            next = Some((place.0 + 1, place.1 + records));
            at = end.next_multiple_of(PAGE);
            assert!(is_zero(&file[end..at]));
        }
    }
    if control.clean {
        assert_eq!(next.unwrap().1, control.redo);
    }
    kinds
}

fn read_record(mut rest: &[u8]) -> [usize; 2] {
    let mut kinds = [0; 2];
    assert_eq!(take(&mut rest, 1), [1]);
    while !rest.is_empty() {
        let page = number(take(&mut rest, 8));
        let kind = usize::from(take(&mut rest, 1)[0]);
        kinds[kind] += 1;
        if kind == 0 {
            assert_eq!(number(&take(&mut rest, PAGE)[8..16]), page);
            continue;
        }
        take(&mut rest, 8);
        for _ in 0..number(take(&mut rest, 2)) {
            let at = number(take(&mut rest, 2)) as usize;
            let len = number(take(&mut rest, 2)) as usize;
            // Never the checksum or the LSN.
            let end = at + len;
            assert!(len > 0 && end <= PAGE && (end <= 16 || at >= 24) && at >= 4);
            take(&mut rest, len);
        }
    }
    kinds
}

/// Everything in a closed database.
#[derive(Debug, Default, PartialEq)]
struct Dump {
    namespaces: BTreeMap<Vec<u8>, Tree>,
    /// Limit and pages in use.
    quotas: BTreeMap<Vec<u8>, (u64, u64)>,
    /// Roots of the removed trees that are not free yet.
    removed: Vec<u64>,
}

struct Data<'a> {
    file: &'a [u8],
}

impl Dump {
    fn read(dir: &Path) -> Self {
        let files = files(dir);
        let file = |name| &files.iter().find(|file| file.0 == name).unwrap().1;
        let control = read_control(file("control"));
        assert!(control.clean);
        read_log(&files, &control);
        let data = Data { file: file("data") };
        let bitmap = data.page(0, 4);
        assert_eq!(number(&bitmap[28..32]), crc32(&control.database).into());
        assert_eq!((bitmap[5], number(&bitmap[32..40])), (0, 1));

        let (mut roots, mut quotas) = (BTreeMap::new(), Vec::new());
        let mut dump = Dump::default();
        for (key, value) in data.tree(1) {
            // Names have at most 255 bytes, and the others are longer.
            match key.len() {
                1..=255 => {
                    assert_eq!(value.len(), 8);
                    roots.insert(number(&value), key.clone());
                    dump.namespaces.insert(key, data.tree(number(&value)));
                }
                256 | 264 => {
                    let (prefix, root) = key.split_at(key.len() - 8);
                    assert!(prefix.iter().all(|byte| *byte == 0xff));
                    let root = u64::from_be_bytes(root.try_into().unwrap());
                    if key.len() == 256 {
                        assert_eq!(value, root.to_le_bytes());
                        dump.removed.push(root);
                    } else {
                        assert_eq!(value.len(), 16);
                        quotas.push((root, (number(&value[..8]), number(&value[8..]))));
                    }
                }
                _ => panic!("another kind of entry in the catalog"),
            }
        }
        for (root, quota) in quotas {
            match roots.get(&root) {
                Some(name) => drop(dump.quotas.insert(name.clone(), quota)),
                None => assert!(dump.removed.contains(&root)),
            }
        }
        dump
    }

    /// Without what is never the same twice: the time of the changes, and the salt and
    /// the hash of the passwords.
    fn without_random(mut self) -> Self {
        for change in self.namespaces.get_mut(CHANGES).unwrap().values_mut() {
            change[11..19].fill(0);
        }
        for user in self.namespaces.get_mut(INTERNAL).unwrap().values_mut() {
            // Version 2 has the number of the change before the hash.
            let hash = match user[0] {
                1 => 1,
                2 => 9,
                _ => panic!("another version"),
            };
            let text = String::from_utf8(user.split_off(hash)).unwrap();
            let (rest, hash) = text.rsplit_once('$').unwrap();
            let (rest, salt) = rest.rsplit_once('$').unwrap();
            let lengths = format!("{rest} {} {}", salt.len(), hash.len());
            user.extend(lengths.into_bytes());
        }
        self
    }

    /// The same, with the first version of the record of each user, if the numbers of
    /// the changes that made the passwords are these.
    fn with_old_users(mut self, numbers: &[(&str, u64)]) -> Self {
        let users = self.namespaces.get_mut(INTERNAL).unwrap();
        assert_eq!(users.len(), numbers.len());
        for (user, change) in numbers {
            let record = users.get_mut(user.as_bytes()).unwrap();
            assert_eq!((record[0], number(&record[1..9])), (2, *change), "{user}");
            record.splice(..9, [1]);
        }
        // From which change on they have numbers.
        let counts = self.namespaces.get_mut(COUNT).unwrap();
        let first = counts.remove(&b"numbered-passwords"[..]);
        assert_eq!(first, Some(vec![0; 8]));
        self
    }
}

impl<'a> Data<'a> {
    /// A page in use, of this kind.
    fn page(&self, id: u64, kind: u8) -> &'a [u8] {
        let at = id as usize * PAGE;
        let page = &self.file[at..at + PAGE];
        assert_eq!(number(&page[..4]), crc32(&page[4..]).into(), "page {id}");
        assert_eq!((page[4], number(&page[8..16])), (kind, id));
        assert!(is_zero(&page[26..28]) && (id == 0 || is_zero(&page[28..32])));
        let bit = 40 + id as usize / 8;
        assert!(
            self.file[bit] & (1 << (id % 8)) != 0,
            "page {id} is not in use"
        );
        page
    }

    fn tree(&self, root: u64) -> Tree {
        let mut tree = Tree::new();
        self.collect(root, None, &mut tree);
        tree
    }

    fn collect(&self, id: u64, level: Option<u8>, tree: &mut Tree) {
        let at = id as usize * PAGE;
        let found = self.file[at + 5];
        assert_eq!(found, level.unwrap_or(found));
        let page = self.page(id, if found == 0 { 1 } else { 2 });
        let link = number(&page[32..40]);
        if let Some(below) = found.checked_sub(1) {
            self.collect(link, Some(below), tree);
        } else {
            assert_eq!(link, 0);
        }
        for i in 0..number(&page[6..8]) as usize {
            let at = number(&page[40 + 2 * i..][..2]) as usize;
            assert!(at >= number(&page[24..26]) as usize);
            let mut rest = &page[at..];
            let len = number(take(&mut rest, 2)) as usize;
            if found > 0 {
                let child = number(take(&mut rest, 8));
                let first = take(&mut rest, len);
                assert!(
                    tree.last_key_value()
                        .is_none_or(|(key, _)| &key[..] < first)
                );
                self.collect(child, Some(found - 1), tree);
                continue;
            }
            let size = number(take(&mut rest, 4)) as usize;
            let key = take(&mut rest, len);
            let value = match size.checked_sub(1 << 31) {
                None => take(&mut rest, size).to_vec(),
                Some(size) => self.overflow(size, take(&mut rest, 24)),
            };
            assert!(
                tree.last_key_value()
                    .is_none_or(|(last, _)| &last[..] < key)
            );
            tree.insert(key.into(), value);
        }
    }

    /// A value outside the leaf.
    fn overflow(&self, size: usize, reference: &[u8]) -> Vec<u8> {
        let (first, identity) = reference.split_at(8);
        let page = self.page(number(first), 3);
        let others = number(&page[6..8]) as usize;
        let (ids, data) = page[56..].split_at(8 * others);
        assert_eq!(page[40..56], *identity);
        let mut value = data.to_vec();
        for id in ids.chunks(8) {
            let page = self.page(number(id), 3);
            assert_eq!(page[40..56], *identity);
            assert!(is_zero(&page[6..8]));
            value.extend(&page[56..]);
        }
        assert!(value.len() >= size && value.len() - size < PAGE);
        assert!(is_zero(&value[size..]));
        value.truncate(size);
        value
    }
}

// The tests.

/// Checks an example, and leaves it closed.
fn check(folder: Folder, crashed: bool) -> Folder {
    let mut db = folder.open();
    assert_eq!(db.discarded(), None);
    db.verify().unwrap();
    let mut names = vec![
        STRANGE.to_vec(),
        b"app".into(),
        b"old".into(),
        b"two".into(),
    ];
    let mut app = app();
    let mut access = vec![(b"app".to_vec(), BOTH)];
    if crashed {
        names.remove(2);
        app = app_later();
        access[0].1 = READ;
    }
    assert_eq!(list_namespaces(&db).unwrap(), names);
    let all = |name: &[u8]| {
        use std::ops::Bound::Unbounded;
        let space = db.namespace(name).unwrap().unwrap();
        let scan = space
            .range_scan(Unbounded, Unbounded, 1000, 1 << 20)
            .unwrap();
        assert!(!scan.more);
        scan.items.into_iter().collect::<Tree>()
    };
    assert!(all(b"app") == app);
    assert!(all(b"two") == two());
    assert!(all(STRANGE).is_empty());
    assert!(db.namespace(b"gone").unwrap().is_none());
    let two = db.namespace(b"two").unwrap().unwrap();
    let quota = two.quota().unwrap().unwrap();
    assert_eq!((quota.limit, quota.used), (if crashed { 4 } else { 30 }, 3));
    drop(two);

    let users = list_users(&db).unwrap();
    let users: Vec<_> = users
        .iter()
        .map(|user| {
            (
                &user.name[..],
                user.administrator,
                user.access.clone().into_iter().collect::<Vec<_>>(),
            )
        })
        .collect();
    let bia = vec![(b"app".to_vec(), READ), (b"two".to_vec(), READ)];
    assert_eq!(users, [("ana", true, access), ("bia", false, bia)]);
    let mut expected = vec![
        ("ana", Action::MakeAdministrator),
        ("ana", Action::CreateUser),
        ("bia", Action::CreateUser),
        ("cai", Action::CreateUser),
        ("ana", Action::Grant(b"app".into(), BOTH)),
        ("bia", Action::Grant(b"app".into(), READ)),
        ("bia", Action::Grant(b"two".into(), BOTH)),
        ("bia", Action::Revoke(b"two".into(), WRITE)),
        ("ana", Action::Grant(b"gone".into(), BOTH)),
        ("cai", Action::Grant(b"app".into(), BOTH)),
        ("bia", Action::SetPassword),
        ("cai", Action::RemoveUser),
        ("", Action::RemoveNamespace(b"gone".into())),
        ("", Action::NamespaceRemoved(b"gone".into())),
    ];
    if crashed {
        expected.extend([
            ("ana", Action::Revoke(b"app".into(), WRITE)),
            ("", Action::RemoveNamespace(b"old".into())),
            ("", Action::NamespaceRemoved(b"old".into())),
        ]);
    }
    let changes = list_changes(&db).unwrap();
    assert!(changes.iter().all(|change| change.by.is_none()));
    let changes = changes.into_iter().map(|c| (c.user, c.action));
    let expected = expected.into_iter().map(|(user, a)| (user.to_owned(), a));
    assert!(changes.eq(expected));

    let server = serve(db, folder, Settings::default(), true);
    let wrong = error(ErrorCode::LoginFailed);
    for (user, password, answer) in [
        ("ana", PASSWORD, Response::Done),
        ("ana", NEW_PASSWORD, wrong.clone()),
        ("bia", NEW_PASSWORD, Response::Done),
        ("bia", PASSWORD, wrong.clone()),
        ("cai", PASSWORD, wrong),
    ] {
        server.connect().ask(login(user, password), answer);
    }
    server.stop()
}

#[test]
fn an_old_closed_database_opens_with_everything() {
    let folder = example("closed");
    let before = Dump::read(&folder.0);
    let folder = check(folder, false);
    // Opening it changes nothing in it.
    assert!(Dump::read(&folder.0) == before);
}

#[test]
fn an_old_database_is_recovered_from_its_log() {
    let folder = example("crashed");
    let files = files(&folder.0);
    let control = files.iter().find(|(name, _)| name == "control").unwrap();
    let control = read_control(&control.1);
    assert!(!control.clean);
    // Both kinds of change are there to be recovered.
    let [whole, parts] = read_log(&files, &control);
    assert!(whole > 0 && parts > 0, "{whole} and {parts}");
    let folder = check(folder, true);
    finish_freeing(&folder.0);
    let dump = Dump::read(&folder.0);
    assert!(dump.namespaces[&b"app"[..]] == app_later());
    assert_eq!(dump.quotas, [(b"two".to_vec(), (4, 3))].into());
}

/// Only the record of each user has another version now.
#[test]
fn a_new_database_is_written_like_the_old_one() {
    let users = [("ana", 1), ("bia", 10)];
    let (old, new) = (example("closed"), Folder::new());
    write_closed(&new.0);
    let old = Dump::read(&old.0).without_random();
    let written = Dump::read(&new.0).with_old_users(&users);
    assert!(written.without_random() == old);
    let old = example("crashed");
    write_crashed(&new.0);
    let [old, new] = [old, new].map(|folder| {
        folder.open().close().unwrap();
        finish_freeing(&folder.0);
        Dump::read(&folder.0)
    });
    let new = new.with_old_users(&users);
    assert!(new.without_random() == old.without_random());
}

/// The records from before stay as they are until the password changes, and the others
/// are not touched by opening.
#[test]
fn users_of_both_versions_are_in_the_same_database() {
    let old = Dump::read(&example("closed").0);
    for name in ["closed-2", "crashed-2"] {
        let is_half = name == "crashed-2";
        let folder = example(name);
        if is_half {
            let files = files(&folder.0);
            let control = files.iter().find(|(name, _)| name == "control").unwrap();
            assert!(!read_control(&control.1).clean);
        }
        let db = folder.open();
        assert_eq!(db.discarded(), None);
        let outdated: Vec<_> = list_users(&db)
            .unwrap()
            .into_iter()
            .filter(|user| !user.has_current_password)
            .map(|user| user.name)
            .collect();
        assert_eq!(outdated, ["dan"][..usize::from(is_half)]);
        db.close().unwrap();
        let dump = Dump::read(&folder.0);
        let users = &dump.namespaces[INTERNAL];
        assert_eq!(users.len(), 3);
        // The same bytes as in the first example.
        assert_eq!(users[&b"ana"[..]], old.namespaces[INTERNAL][&b"ana"[..]]);
        for (user, change) in [("bia", 14), ("dan", 15)] {
            let record = &users[user.as_bytes()];
            assert_eq!((record[0], number(&record[1..9])), (2, change));
        }
        assert_eq!(dump.namespaces[CHANGES].len(), 17 + usize::from(is_half));
        let first = &b"numbered-passwords"[..];
        assert!(!old.namespaces[COUNT].contains_key(first));
        assert_eq!(dump.namespaces[COUNT][first], 14_u64.to_le_bytes());

        let server = serve(folder.open(), folder, Settings::default(), true);
        let wrong = || error(ErrorCode::LoginFailed);
        let dan = if is_half { wrong() } else { Response::Done };
        for (user, password, answer) in [
            ("ana", PASSWORD, Response::Done),
            ("bia", PASSWORD, Response::Done),
            ("bia", NEW_PASSWORD, wrong()),
            ("dan", NEW_PASSWORD, dan),
            ("dan", PASSWORD, wrong()),
        ] {
            server.connect().ask(login(user, password), answer);
        }
        let folder = server.stop();
        let db = folder.open();
        set_password(&db, "dan", PASSWORD).unwrap();
        assert!(list_users(&db).unwrap()[2].has_current_password);
        db.close().unwrap();
    }
}

#[test]
fn an_old_database_goes_on_as_in_the_new_examples() {
    let new = example("closed");
    write_closed_2(&new.0);
    let expected = Dump::read(&example("closed-2").0).without_random();
    assert!(Dump::read(&new.0).without_random() == expected);
    write_crashed_2(&new.0);
    let [expected, new] = [example("crashed-2"), new].map(|folder| {
        folder.open().close().unwrap();
        Dump::read(&folder.0).without_random()
    });
    assert!(expected == new);
}

/// Changes a file.
fn edit(dir: &Path, name: &str, change: impl FnOnce(&mut Vec<u8>)) {
    let path = dir.join(name);
    let mut bytes = fs::read(&path).unwrap();
    change(&mut bytes);
    fs::write(path, bytes).unwrap();
}

fn first_segment(dir: &Path) -> String {
    let mut names = files(dir).into_iter().map(|(name, _)| name);
    names.find(|name| name.ends_with(".wal")).unwrap()
}

/// The same slot with the next version of the format.
fn newer_control(file: &mut [u8], slots: Range<usize>) {
    for slot in slots {
        let slot = &mut file[slot * PAGE..][..PAGE];
        slot[6] = 2;
        let crc = crc32(&slot[..44]);
        slot[44..48].copy_from_slice(&crc.to_le_bytes());
    }
}

#[test]
fn files_of_a_newer_version_are_refused_and_stay_the_same() {
    for name in ["closed", "crashed"] {
        for case in ["one slot", "the other", "both", "log"] {
            let folder = example(name);
            let dir = &folder.0;
            match case {
                "one slot" => edit(dir, "control", |file| newer_control(file, 0..1)),
                "the other" => edit(dir, "control", |file| newer_control(file, 1..2)),
                "both" => edit(dir, "control", |file| newer_control(file, 0..2)),
                _ => edit(dir, &first_segment(dir), |file| file[6] = 2),
            }
            let before = files(dir);
            let result = Db::open(dir, Options::default());
            let is_clear = matches!(result, Err(Error::UnsupportedVersion));
            assert!(is_clear, "{name}, {case}");
            for args in [&["list-users"][..], &["--port", "0"]] {
                let output = program(args, dir).output().unwrap();
                let shown = text(&output);
                assert!(!output.status.success() && shown.contains("unsupported"));
            }
            assert!(files(dir) == before, "{name}, {case}");
        }
    }
}

#[test]
fn users_and_changes_of_a_newer_version_are_refused_and_stay_the_same() {
    for (space, key, newer) in [
        (INTERNAL, &b"bia"[..], 3),
        (CHANGES, &[0, 0, 0, 0, 0, 0, 0, 13], 2),
    ] {
        let folder = example("closed");
        let dir = &folder.0;
        let db = folder.open();
        let namespace = db.namespace(space).unwrap().unwrap();
        let mut record = namespace.get(key).unwrap().unwrap();
        assert_eq!(record[0], 1);
        record[0] = newer;
        namespace.put(key, &record).unwrap();
        drop(namespace);
        if space == CHANGES {
            let result = list_users(&db);
            assert!(matches!(result, Err(UserError::UnreadableAccess)));
        }
        db.close().unwrap();
        let before = Dump::read(dir);
        assert!(before.namespaces.contains_key(COUNT));
        let shown = run_program(&["--port", "0"], dir).err().unwrap();
        assert!(shown.contains("written by another version"), "{shown}");
        // It ended without closing the database, which is only in the control file.
        folder.open().close().unwrap();
        assert!(Dump::read(dir) == before);
    }
}
