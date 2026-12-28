use std::ops::Bound;
use std::thread;
use std::time::Instant;

use noether_storage::{Error, Options};
use proptest::prelude::*;

use super::*;
use crate::Settings;
use crate::live::Live;
use crate::login::Logins;
use crate::users::{
    Session, Users, create_user, encode, list_namespaces, new_hash, remove_user, set_password,
    store_new_user,
};

#[allow(dead_code)]
#[path = "../../../noether-wal/tests/common/mod.rs"]
mod common;

use common::{Disk, Rng};

const READ_ONLY: Rights = Rights {
    read: true,
    write: false,
};
const WRITE_ONLY: Rights = Rights {
    read: false,
    write: true,
};
const BOTH: Rights = Rights {
    read: true,
    write: true,
};
const NONE: Rights = Rights {
    read: false,
    write: false,
};

/// Where a database is, so that it can be cut and opened again.
struct Disks {
    data: Disk,
    log: Disk,
}

impl Disks {
    fn open(&self) -> Db<Disk> {
        let mut options = Options::default();
        options.cache_pages = 256;
        Db::open_in(self.data.clone(), self.log.clone(), options).unwrap()
    }

    fn copy(&self) -> Self {
        let (data, log) = self.data.snapshot_both(&self.log);
        Disks { data, log }
    }

    fn crash(&self, rng: &mut Rng) -> Self {
        let (data, log) = self.data.crash_both(&self.log, rng);
        Disks { data, log }
    }
}

/// A database with the namespaces `app` and `other`, prepared by `prepare`.
fn new(prepare: impl FnOnce(&Db<Disk>)) -> Disks {
    let disks = Disks {
        data: Disk::default(),
        log: Disk::default(),
    };
    let db = disks.open();
    db.create_namespace(b"app").unwrap();
    db.create_namespace(b"other").unwrap();
    prepare(&db);
    db.close().unwrap();
    disks
}

fn change(action: Action) -> Change {
    Change {
        when: UNIX_EPOCH + Duration::from_secs(1_800_000_000),
        by: None,
        user: "ana".into(),
        action,
    }
}

fn rights() -> impl Strategy<Value = Rights> {
    (any::<bool>(), any::<bool>()).prop_map(|(read, write)| Rights { read, write })
}

proptest! {
    #[test]
    fn a_change_has_only_one_encoding(
        kind in 0..8,
        rights in rights().prop_filter("something changes", |r| !r.is_empty()),
        by in proptest::option::of("[a-zç]{1,30}"),
        user in "[a-zç]{1,30}",
        name in proptest::collection::vec(any::<u8>(), 1..=MAX_NAME),
        seconds in 0..1_u64 << 39,
        number in any::<u64>(),
        other in any::<u64>(),
    ) {
        let action = match kind {
            _ if is_internal(&name) => Action::MakeAdministrator,
            0 => Action::Grant(name, rights),
            1 => Action::Revoke(name, rights),
            2 => Action::CreateUser,
            3 => Action::SetPassword,
            4 => Action::RemoveUser,
            5 => Action::RemoveNamespace(name),
            6 => Action::NamespaceRemoved(name),
            _ => Action::MakeAdministrator,
        };
        let when = UNIX_EPOCH + Duration::from_secs(seconds);
        // These are about no user.
        let is_removal =
            matches!(action, Action::RemoveNamespace(_) | Action::NamespaceRemoved(_));
        let user = if is_removal { String::new() } else { user };
        let change = Change { when, by, user, action };
        let record = change.encode(number);
        prop_assert_eq!(Change::decode(number, &record), Some(change));
        prop_assert!(other == number || Change::decode(other, &record).is_none());
    }

    #[test]
    fn no_bytes_are_read_in_two_ways(
        start in (1..3_u8, 1..10_u8, 0..5_u8),
        rest in proptest::collection::vec(0..5_u8, 0..40),
    ) {
        let record = [&[start.0, start.1, start.2][..], &7_u64.to_le_bytes(), &rest].concat();
        if let Some(change) = Change::decode(7, &record) {
            prop_assert_eq!(change.encode(7), record);
        }
    }

    /// Compared with a simple list of what each user has.
    #[test]
    fn grants_and_revokes_add_up(
        changes in proptest::collection::vec((0..3_usize, 0..3_usize, any::<bool>(), rights()), 0..40),
    ) {
        let mut permissions = Permissions::default();
        let mut model = [[NONE; 3]; 3];
        for (user, space, gives, rights) in changes {
            let had: &mut Rights = &mut model[user][space];
            let namespace = vec![b'a' + space as u8];
            let action = match gives {
                true => {
                    had.read |= rights.read;
                    had.write |= rights.write;
                    Action::Grant(namespace, rights)
                }
                false => {
                    had.read &= !rights.read;
                    had.write &= !rights.write;
                    Action::Revoke(namespace, rights)
                }
            };
            permissions.apply(Change { user: user.to_string(), ..change(action) }).unwrap();
        }
        for (user, spaces) in model.iter().enumerate() {
            let access = permissions.take(&user.to_string());
            for (space, had) in spaces.iter().enumerate() {
                let space = [b'a' + space as u8];
                prop_assert_eq!(access.allows(&space, READ_ONLY), had.read);
                prop_assert_eq!(access.allows(&space, WRITE_ONLY), had.write);
                prop_assert_eq!(access.allows(&space, BOTH), had.read && had.write);
            }
            prop_assert!(!access.allows(b"d", READ_ONLY));
        }
    }
}

#[test]
fn internal_namespaces_and_empty_requests_are_never_allowed() {
    let grants = [CHANGES, b"\0users", b"app"].map(|name| (name.to_vec(), BOTH));
    let only = Access::Only(Arc::new(grants.into()));
    for access in [&Access::Everything, &only] {
        assert!(!access.allows(CHANGES, READ_ONLY));
        assert!(!access.allows(b"\0users", WRITE_ONLY));
        assert!(access.allows(b"app", BOTH));
    }
    assert!(!only.allows(b"app", NONE));
    assert!(!only.allows(b"", READ_ONLY));
}

#[test]
fn damaged_changes_are_refused() {
    let good = change(Action::Grant(b"app".into(), READ_ONLY)).encode(5);
    assert!(Change::decode(5, &good).is_some());
    let damage = |at: usize, byte| {
        let mut record = good.clone();
        record[at] = byte;
        record
    };
    let mut cases = vec![
        Vec::new(),
        damage(0, RECORD + 1),
        damage(1, 0),
        damage(1, REMOVE_USER + 1),
        // Rights that do not exist, and none.
        damage(2, 4),
        damage(2, 0),
        // These do not have a namespace.
        damage(1, MAKE_ADMINISTRATOR),
        damage(1, CREATE_USER),
        damage(1, SET_PASSWORD),
        damage(1, REMOVE_USER),
        // Another number.
        damage(3, 4),
        damage(10, 1),
        // Lengths that go too far, and a user without a name.
        damage(19, 200),
        damage(20, 200),
        damage(20, 0),
        damage(21, b'\n'),
        damage(21, 0xff),
        // An internal namespace.
        damage(24, 0),
        [&good[..24], &[b'x'; MAX_NAME + 1]].concat(),
    ];
    cases.extend((0..=24).map(|len| good[..len].to_vec()));
    for record in cases {
        assert_eq!(Change::decode(5, &record), None, "{record:?}");
    }
}

fn get(db: &Db<Disk>, number: u64) -> Vec<u8> {
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.get(&number.to_be_bytes()).unwrap().unwrap()
}

fn put(db: &Db<Disk>, number: u64, record: &[u8]) {
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.put(&number.to_be_bytes(), record).unwrap();
}

fn delete(db: &Db<Disk>, number: u64) {
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.delete(&number.to_be_bytes()).unwrap();
}

fn set_count(db: &Db<Disk>, count: u64) {
    let counts = db.namespace(COUNT).unwrap().unwrap();
    counts.put(COUNT_KEY, &count.to_le_bytes()).unwrap();
}

fn set_numbered(db: &Db<Disk>, value: &[u8]) {
    let counts = db.namespace(COUNT).unwrap().unwrap();
    counts.put(NUMBERED_KEY, value).unwrap();
}

/// How many changes there are, and the stored count, without repairing anything.
fn counts(db: &Db<Disk>) -> (u64, Option<u64>) {
    let mut changes = 0;
    let counted = read_changes(db, |_| {
        changes += 1;
        Ok(())
    })
    .unwrap();
    (changes, counted)
}

/// As it was made before permissions: a user, and nothing about access.
fn before_permissions(db: &Db<Disk>, user: &str) {
    let other = new(|db| create_user(db, user, "x").unwrap());
    let other = other.open();
    let users = other.namespace(b"\0users").unwrap().unwrap();
    let record = users.get(user.as_bytes()).unwrap().unwrap();
    let users = create_internal(db, b"\0users").unwrap();
    users
        .put(user.as_bytes(), &without_number(&record))
        .unwrap();
}

/// The same password in the first version of the record.
fn without_number(record: &[u8]) -> Vec<u8> {
    assert_eq!(record[0], 2);
    [&[1], &record[9..]].concat()
}

/// As the version before the numbers left it: the changes are there, and nothing tells
/// which one made each password.
fn before_numbers(db: &Db<Disk>) {
    for name in user_names(db, &Permissions::load(db).unwrap()).unwrap() {
        store(db, &name, &without_number(&stored(db, &name)));
    }
    let counts = db.namespace(COUNT).unwrap().unwrap();
    counts.delete(NUMBERED_KEY).unwrap();
}

/// See [`NUMBERED_KEY`].
fn numbered(db: &Db<Disk>) -> Option<u64> {
    read_number(db, NUMBERED_KEY).unwrap()
}

/// Each page of the data goes back to what it was before the last change, one at a time.
#[test]
fn an_old_page_never_gives_an_access_back() {
    const PAGE: usize = 4096;
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        grant(db, "ana", b"app", BOTH).unwrap();
    });
    let name = "data";
    let old = disks.data.contents(name);
    let db = disks.open();
    revoke(&db, "ana", b"app", BOTH).unwrap();
    db.close().unwrap();
    let new = disks.data.contents(name);
    let (mut changed, mut refused) = (0, 0);
    for (n, page) in old.chunks(PAGE).enumerate() {
        let at = n * PAGE..n * PAGE + page.len();
        if new[at.clone()] == *page {
            continue;
        }
        changed += 1;
        let damaged = disks.copy();
        let mut bytes = new.clone();
        bytes[at].copy_from_slice(page);
        damaged.data.set_contents(name, bytes);
        match Permissions::load(&damaged.open()) {
            Ok(mut permissions) => {
                let access = permissions.take("ana");
                assert!(!access.allows(b"app", READ_ONLY) && !access.allows(b"app", WRITE_ONLY));
            }
            Err(e) => {
                assert!(matches!(e, UserError::UnreadableAccess), "{e}");
                refused += 1;
            }
        }
    }
    assert!(changed >= 2 && refused >= 1, "{changed} {refused}");
}

/// A crash right after a change and before its count, also after the first one.
#[test]
fn a_change_without_its_count_is_kept_and_counted() {
    let disks = new(|db| {
        before_permissions(db, "ana");
        let mut permissions = Permissions::load(db).unwrap();
        permissions.set_administrator(db, "ana").unwrap();
        set_count(db, 0);
    });
    let db = disks.open();
    assert_eq!(counts(&db), (1, Some(0)));
    Users::load(&db).unwrap();
    assert_eq!(counts(&db), (1, Some(1)));
    grant(&db, "ana", b"app", BOTH).unwrap();
    revoke(&db, "ana", b"app", BOTH).unwrap();
    set_count(&db, 2);
    // The next change does not leave the count two behind.
    grant(&db, "ana", b"other", READ_ONLY).unwrap();
    assert_eq!(counts(&db), (4, Some(4)));
    let ana = &list_users(&db).unwrap()[0];
    assert!(ana.administrator);
    assert_eq!(ana.access, [(b"other".to_vec(), READ_ONLY)].into());
}

#[test]
fn a_missing_or_strange_change_stops_everything() {
    type Damage = fn(&Db<Disk>);
    let damages: [Damage; 18] = [
        // The one that took the access away, in the middle and at the end.
        |db| delete(db, 3),
        |db| delete(db, 5),
        |db| delete(db, 0),
        |db| (0..6).for_each(|number| delete(db, number)),
        // An old one that gives access, as if it was new or in the place of another.
        |db| put(db, 6, &get(db, 2)),
        |db| put(db, 5, &get(db, 2)),
        // One that gives and one that takes away, swapped.
        |db| {
            let (gives, takes) = (get(db, 4), get(db, 5));
            put(db, 4, &takes);
            put(db, 5, &gives);
        },
        |db| put(db, 3, b""),
        |db| {
            let changes = db.namespace(CHANGES).unwrap().unwrap();
            changes.put(b"x", b"x").unwrap();
        },
        // The count: missing, with another size, too large, and too small for a crash.
        |db| {
            let count = db.namespace(COUNT).unwrap().unwrap();
            count.delete(COUNT_KEY).unwrap();
        },
        |db| {
            let count = db.namespace(COUNT).unwrap().unwrap();
            count.put(COUNT_KEY, &[6]).unwrap();
        },
        |db| set_count(db, 7),
        |db| set_count(db, 4),
        // From where the passwords have numbers: missing although one has it, with
        // another size, and after the next change.
        |db| {
            let count = db.namespace(COUNT).unwrap().unwrap();
            count.delete(NUMBERED_KEY).unwrap();
        },
        |db| set_numbered(db, &[]),
        |db| set_numbered(db, &[0; 7]),
        |db| set_numbered(db, &[0; 9]),
        |db| set_numbered(db, &7_u64.to_le_bytes()),
    ];
    for damage in damages {
        let disks = new(|db| {
            create_user(db, "ana", "x").unwrap();
            grant(db, "ana", b"app", BOTH).unwrap();
            revoke(db, "ana", b"app", BOTH).unwrap();
            grant(db, "ana", b"other", BOTH).unwrap();
            revoke(db, "ana", b"other", WRITE_ONLY).unwrap();
            Users::load(db).unwrap();
            damage(db);
        });
        let db = disks.open();
        let unreadable = |e| matches!(e, UserError::UnreadableAccess);
        assert!(Users::load(&db).err().is_some_and(unreadable));
        assert!(list_users(&db).err().is_some_and(unreadable));
        assert!(list_changes(&db).err().is_some_and(unreadable));
        // It does not write over what is left either.
        assert!(
            grant(&db, "ana", b"app", BOTH)
                .err()
                .is_some_and(unreadable)
        );
        assert!(create_user(&db, "bia", "x").err().is_some_and(unreadable));
    }
}

/// Everything that commands can change, and whether the password `x` is the one of `ana`.
type State = (Vec<UserInfo>, Vec<Action>, bool);

fn state(disks: &Disks) -> State {
    let db = disks.open();
    let changes = list_changes(&db).unwrap();
    let users = Users::load(&db).unwrap();
    let listed = list_users(&db).unwrap();
    // What the server applies is what is listed.
    for user in &listed {
        let access = Permissions::load(&db).unwrap().take(&user.name);
        for namespace in [&b"app"[..], b"other"] {
            let rights = user.access.get(namespace).copied().unwrap_or_default();
            assert_eq!(access.allows(namespace, READ_ONLY), rights.read);
            assert_eq!(access.allows(namespace, WRITE_ONLY), rights.write);
        }
    }
    // Reading was enough to delete the users whose removal was recorded.
    let mut stored = Vec::new();
    for_each(&db, b"\0users", |name, _| {
        stored.push(name.to_vec());
        Ok(())
    })
    .unwrap();
    assert!(
        stored
            .iter()
            .eq(listed.iter().map(|user| user.name.as_bytes()))
    );
    let actions = changes.into_iter().map(|change| change.action).collect();
    (listed, actions, users.verify("ana", "x").is_some())
}

/// Cuts a command at every write and sync, and loses part of what was not durable.
/// `allowed` tells which states can be found in the middle, besides the ones before
/// and after. Returns how many cuts were between a change and its count.
fn cut_everywhere(
    disks: &Disks,
    run: impl Fn(&Db<Disk>) -> Result<(), UserError>,
    allowed: impl Fn(&State) -> bool,
) -> u32 {
    let before = state(disks);
    let whole = disks.copy();
    let db = whole.open();
    run(&db).unwrap();
    drop(db);
    let after = state(&whole);
    assert!(before != after);
    let mut rng = Rng(7);
    let (mut failed, mut behind) = (0, 0);
    for by_sync in [false, true] {
        for n in 0.. {
            let disks = disks.copy();
            let db = disks.open();
            match by_sync {
                true => disks.log.fail_sync_after(n),
                false => disks.log.fail_write_after(n),
            }
            let result = run(&db);
            let crashed = disks.crash(&mut rng);
            drop(db);
            let (changes, counted) = counts(&crashed.copy().open());
            behind += u32::from(changes > counted.unwrap_or(0));
            let found = state(&crashed);
            // Reading the state was enough to repair it.
            let (changes, counted) = counts(&crashed.open());
            assert_eq!(changes, counted.unwrap_or(0));
            if result.is_ok() {
                assert_eq!(found, after);
                break;
            }
            failed += 1;
            assert!(
                found == before || found == after || allowed(&found),
                "{found:?}"
            );
            // Running it again finishes the work.
            if found != after {
                let db = crashed.open();
                run(&db).unwrap();
                drop(db);
                let (users, _, password) = state(&crashed);
                assert_eq!((users, password), (after.0.clone(), after.2));
            }
        }
    }
    assert!(failed > 0, "no cut happened");
    behind
}

#[test]
fn a_crash_leaves_a_change_and_its_record_or_neither() {
    let disks = new(|db| create_user(db, "ana", "x").unwrap());
    let give = |db: &Db<Disk>| grant(db, "ana", b"app", BOTH).map(drop);
    assert!(cut_everywhere(&disks, give, |_| false) > 0);

    let db = disks.open();
    give(&db).unwrap();
    db.close().unwrap();
    let take = |db: &Db<Disk>| revoke(db, "ana", b"app", WRITE_ONLY).map(drop);
    assert!(cut_everywhere(&disks, take, |_| false) > 0);
    let replace = |db: &Db<Disk>| set_password(db, "ana", "y");
    // Recorded, and not done yet: neither password works, and the listing says so.
    let mut users = state(&disks).0;
    users[0].has_current_password = false;
    let recorded = |(now, changes, old_password): &State| {
        *now == users && changes.last() == Some(&Action::SetPassword) && !*old_password
    };
    assert!(cut_everywhere(&disks, replace, recorded) > 0);
}

#[test]
fn a_crash_while_creating_a_user_never_loses_who_was_the_first() {
    // From before permissions: a user, and no record of any change.
    let old = new(|db| before_permissions(db, "ana"));
    let (users, changes, password) = state(&old);
    assert!(users[0].administrator && users[0].access.is_empty());
    assert!(changes.is_empty() && password);
    let create = |db: &Db<Disk>| create_user(db, "bia", "z");
    let first_known = |(users, changes, password): &State| {
        users.len() == 1
            && users[0].administrator
            && [Action::MakeAdministrator, Action::CreateUser].starts_with(changes)
            && *password
    };
    assert!(cut_everywhere(&old, create, first_known) > 0);
    let db = old.open();
    create(&db).unwrap();
    let users = list_users(&db).unwrap();
    let roles: Vec<_> = users
        .iter()
        .map(|u| (&u.name[..], u.administrator))
        .collect();
    assert_eq!(roles, [("ana", true), ("bia", false)]);
}

#[test]
fn a_full_disk_refuses_the_change_and_keeps_the_access() {
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        grant(db, "ana", b"app", READ_ONLY).unwrap();
    });
    let before = state(&disks);
    let mut options = Options::default();
    options.cache_pages = 256;
    options.reserve = 1 << 60;
    disks.data.set_free_space(Some(1 << 30));
    let db = Db::open_in(disks.data.clone(), disks.log.clone(), options).unwrap();
    let full = |result: Result<bool, UserError>| {
        matches!(result, Err(UserError::Storage(Error::DiskFull)))
    };
    assert!(full(grant(&db, "ana", b"app", BOTH)));
    assert!(full(revoke(&db, "ana", b"app", READ_ONLY)));
    drop(db);
    disks.data.set_free_space(None);
    assert_eq!(state(&disks), before);
}

#[test]
fn only_real_changes_are_recorded() {
    let disks = new(|db| create_user(db, "ana", "x").unwrap());
    let db = disks.open();
    assert!(grant(&db, "ana", b"app", READ_ONLY).unwrap());
    assert!(!grant(&db, "ana", b"app", READ_ONLY).unwrap());
    // Only what was missing.
    assert!(grant(&db, "ana", b"app", BOTH).unwrap());
    assert!(!revoke(&db, "ana", b"other", BOTH).unwrap());
    assert!(revoke(&db, "ana", b"app", READ_ONLY).unwrap());
    assert!(!revoke(&db, "ana", b"app", READ_ONLY).unwrap());
    assert!(!grant(&db, "ana", b"app", NONE).unwrap());
    for (user, namespace, no_user) in [
        ("bia", &b"app"[..], true),
        ("", b"app", true),
        ("a\nb", b"app", true),
        ("ana", b"missing", false),
        ("ana", b"", false),
        ("ana", CHANGES, false),
        ("ana", b"\0users", false),
        ("ana", &[b'x'; MAX_NAME + 1], false),
    ] {
        for result in [
            grant(&db, user, namespace, BOTH),
            revoke(&db, user, namespace, BOTH),
        ] {
            match result {
                Err(UserError::NoSuchUser) => assert!(no_user),
                Err(UserError::NoSuchNamespace) => assert!(!no_user),
                other => panic!("{other:?}"),
            }
        }
    }
    let changes = list_changes(&db).unwrap();
    assert!(changes.iter().all(|c| c.user == "ana" && c.by.is_none()));
    let actions: Vec<_> = changes.into_iter().map(|change| change.action).collect();
    let app = || b"app".to_vec();
    assert_eq!(
        actions,
        [
            Action::MakeAdministrator,
            Action::CreateUser,
            Action::Grant(app(), READ_ONLY),
            Action::Grant(app(), WRITE_ONLY),
            Action::Revoke(app(), READ_ONLY),
        ]
    );
    // Many changes take more than one scan to read.
    let ana = || change(Action::Grant(app(), READ_ONLY));
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    for n in 5..2100_u64 {
        changes.put(&n.to_be_bytes(), &ana().encode(n)).unwrap();
    }
    set_count(&db, 2100);
    assert_eq!(list_changes(&db).unwrap().len(), 2100);
    let last = changes.range_scan(Bound::Unbounded, Bound::Unbounded, 1, 1);
    assert!(last.unwrap().more);
}

/// Random commands, some cut by a failure of the disk, with power cuts and new starts
/// in between. A command that failed happened entirely or not at all.
#[test]
fn random_commands_match_a_simple_model() {
    const USERS: [&str; 3] = ["ana", "bia", "eva"];
    const SPACES: [&[u8]; 2] = [b"app", b"other"];
    type Model = [[Rights; 2]; 3];
    let read = |db: &Db<Disk>| -> Model {
        let mut permissions = Permissions::load(db).unwrap();
        USERS.map(|user| {
            let access = permissions.take(user);
            SPACES.map(|space| Rights {
                read: access.allows(space, READ_ONLY),
                write: access.allows(space, WRITE_ONLY),
            })
        })
    };
    let (mut cuts, mut done) = (0, 0);
    for seed in 0..12 {
        let mut rng = Rng(seed);
        let mut disks = new(|db| {
            for user in USERS {
                create_user(db, user, "x").unwrap();
            }
        });
        let mut model = Model::default();
        let mut db = disks.open();
        for step in 0..60 {
            let (user, space) = (rng.below(3), rng.below(2));
            let (read_too, write_too) = (rng.coin(), rng.coin());
            let rights = Rights {
                read: read_too,
                write: write_too,
            };
            let gives = rng.coin();
            let had = model[user][space];
            let after = match gives {
                true => Rights {
                    read: had.read || rights.read,
                    write: had.write || rights.write,
                },
                false => Rights {
                    read: had.read && !rights.read,
                    write: had.write && !rights.write,
                },
            };
            let fails = rng.below(4) == 0;
            if fails && rng.coin() {
                disks.log.fail_sync_after(0);
            } else if fails {
                disks.log.fail_write_after(0);
            }
            let command = if gives { grant } else { revoke };
            let result = command(&db, USERS[user], SPACES[space], rights);
            let mut next = model;
            next[user][space] = after;
            match &result {
                Ok(changed) => {
                    assert_eq!(*changed, after != had, "seed {seed}, step {step}");
                    model = next;
                    done += 1;
                }
                Err(_) => cuts += 1,
            }
            if fails || rng.below(5) == 0 {
                let crashed = disks.crash(&mut rng);
                drop(db);
                disks = crashed;
                db = disks.open();
                let found = read(&db);
                if result.is_err() && found == next {
                    model = next;
                }
            }
            assert_eq!(read(&db), model, "seed {seed}, step {step}");
        }
        // The records tell the same story.
        let mut told = Model::default();
        for change in list_changes(&db).unwrap() {
            let user = USERS.iter().position(|user| *user == change.user).unwrap();
            let at = |space: &[u8]| SPACES.iter().position(|name| *name == space).unwrap();
            match change.action {
                Action::Grant(space, rights) => {
                    let had = &mut told[user][at(&space)];
                    // Only what was missing is recorded.
                    assert!(!(had.read && rights.read || had.write && rights.write));
                    *had = had.with(rights);
                }
                Action::Revoke(space, rights) => {
                    let had = &mut told[user][at(&space)];
                    assert_eq!(had.with(rights), *had);
                    *had = had.without(rights);
                }
                Action::MakeAdministrator => assert_eq!(user, 0),
                Action::CreateUser => assert_eq!(told[user], [NONE; 2]),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(told, model, "seed {seed}");
    }
    assert!(cuts > 20 && done > 200, "{cuts} {done}");
}

/// Damage to any part of the files can stop the start or take access away, but never
/// gives more.
#[test]
fn damaged_files_never_give_more_access() {
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        create_user(db, "bia", "x").unwrap();
        grant(db, "ana", b"app", BOTH).unwrap();
        grant(db, "bia", b"app", READ_ONLY).unwrap();
        revoke(db, "ana", b"app", WRITE_ONLY).unwrap();
    });
    let mut rng = Rng(3);
    let mut refused = 0;
    let names = |disk: &Disk| disk.names().into_iter().collect::<Vec<_>>();
    let mut cases = Vec::new();
    for name in names(&disks.data) {
        cases.extend((0..150).map(|_| (true, name.clone())));
    }
    for name in names(&disks.log) {
        cases.extend((0..40).map(|_| (false, name.clone())));
    }
    for (n, (in_data, name)) in cases.into_iter().enumerate() {
        let damaged = disks.copy();
        let disk = if in_data { &damaged.data } else { &damaged.log };
        let mut bytes = disk.contents(&name);
        // Only a part near the start has something, besides zeros.
        let used = bytes
            .iter()
            .rposition(|b| *b != 0)
            .map_or(0, |last| last + 1);
        if used == 0 {
            continue;
        }
        let at = rng.below(used);
        match n % 3 {
            0 => bytes[at] ^= 1 << rng.below(8),
            1 => {
                let end = (at + 512).min(bytes.len());
                bytes[at..end].fill(0);
            }
            _ => bytes.truncate(at),
        }
        disk.set_contents(&name, bytes);
        let mut options = Options::default();
        options.cache_pages = 256;
        let opened = Db::open_in(damaged.data.clone(), damaged.log.clone(), options);
        let loaded = opened.map_err(UserError::from);
        match loaded.and_then(|db| Permissions::load(&db)) {
            Err(_) => refused += 1,
            Ok(mut permissions) => {
                let (ana, bia) = (permissions.take("ana"), permissions.take("bia"));
                for access in [ana, bia] {
                    assert!(!access.allows(b"app", WRITE_ONLY), "{name} at {at}");
                    assert!(!access.allows(b"other", READ_ONLY), "{name} at {at}");
                }
            }
        }
    }
    assert!(refused > 20, "{refused}");
}

#[test]
fn small_details_of_the_records() {
    // A right from another version is not left out, but refused.
    let mut record = change(Action::Grant(b"app".into(), READ_ONLY)).encode(0);
    record[2] |= 4;
    assert_eq!(Change::decode(0, &record), None);
    let mut strange = change(Action::MakeAdministrator);
    strange.by = Some("a\nb".into());
    assert_eq!(Change::decode(0, &strange.encode(0)), None);

    let disks = new(|_| ());
    let db = disks.open();
    // As after a crash before the user itself was stored.
    let mut permissions = Permissions::load(&db).unwrap();
    permissions.set_administrator(&db, "ana").unwrap();
    create_user(&db, "ana", "x").unwrap();
    assert_eq!(list_changes(&db).unwrap().len(), 2);
    grant(&db, "ana", b"app", BOTH).unwrap();
    revoke(&db, "ana", b"app", BOTH).unwrap();
    assert!(list_users(&db).unwrap()[0].access.is_empty());
}

/// The bytes that are already in databases cannot change.
#[test]
fn the_first_kinds_of_change_keep_their_format() {
    let start = |action, rights| {
        let mut record = vec![1, action, rights, 7, 0, 0, 0, 0, 0, 0, 0];
        record.extend([0x00, 0xd2, 0x49, 0x6b, 0, 0, 0, 0, 0, 3]);
        record.extend(b"ana");
        record
    };
    let app = || b"app".to_vec();
    for (action, record) in [
        (Action::Grant(app(), BOTH), [start(1, 3), app()].concat()),
        (
            Action::Revoke(app(), READ_ONLY),
            [start(2, 1), app()].concat(),
        ),
        (Action::MakeAdministrator, start(3, 0)),
        (Action::CreateUser, start(4, 0)),
        (Action::SetPassword, start(5, 0)),
        (Action::RemoveUser, start(6, 0)),
    ] {
        assert_eq!(change(action.clone()).encode(7), record);
        assert_eq!(Change::decode(7, &record), Some(change(action)));
    }
}

/// `bia` has access and is not the administrator.
fn with_bia() -> Disks {
    new(|db| {
        create_user(db, "ana", "x").unwrap();
        create_user(db, "bia", "old").unwrap();
        grant(db, "bia", b"app", BOTH).unwrap();
        grant(db, "bia", b"other", READ_ONLY).unwrap();
    })
}

fn allows_nothing(access: &Access) -> bool {
    [&b"app"[..], b"other"]
        .iter()
        .all(|name| !access.allows(name, READ_ONLY) && !access.allows(name, WRITE_ONLY))
}

fn rights_of(db: &Db<Disk>, user: &str, namespace: &[u8]) -> Rights {
    let access = Permissions::load(db).unwrap().take(user);
    Rights {
        read: access.allows(namespace, READ_ONLY),
        write: access.allows(namespace, WRITE_ONLY),
    }
}

#[test]
fn a_removed_user_leaves_nothing_to_another_with_the_same_name() {
    let disks = with_bia();
    let db = disks.open();
    let is_administrator = |e| matches!(e, UserError::IsAdministrator);
    let missing = |e| matches!(e, UserError::NoSuchUser);
    assert!(remove_user(&db, "ana").err().is_some_and(is_administrator));
    for name in ["eva", "", "a\nb", "Bia"] {
        assert!(remove_user(&db, name).err().is_some_and(missing));
    }
    let changes = list_changes(&db).unwrap();
    remove_user(&db, "bia").unwrap();
    assert!(Users::load(&db).unwrap().verify("bia", "old").is_none());
    assert_eq!(list_users(&db).unwrap().len(), 1);
    assert!(remove_user(&db, "bia").err().is_some_and(missing));
    assert!(set_password(&db, "bia", "x").err().is_some_and(missing));
    assert!(grant(&db, "bia", b"app", BOTH).err().is_some_and(missing));
    // What happened before is still told, and what was refused is not.
    let after = list_changes(&db).unwrap();
    assert_eq!(after[..changes.len()], changes);
    assert_eq!(after.len(), changes.len() + 1);
    let last = after.last().unwrap();
    assert_eq!((&last.user[..], &last.action), ("bia", &Action::RemoveUser));

    create_user(&db, "bia", "new").unwrap();
    let users = Users::load(&db).unwrap();
    assert!(users.verify("bia", "old").is_none());
    assert!(allows_nothing(&users.verify("bia", "new").unwrap()));
    assert!(list_users(&db).unwrap()[1].access.is_empty());
    // Only what is given now.
    grant(&db, "bia", b"other", WRITE_ONLY).unwrap();
    let access = list_users(&db).unwrap().remove(1).access;
    assert_eq!(access, [(b"other".to_vec(), WRITE_ONLY)].into());
}

/// The only user of a database from before permissions is the administrator too.
#[test]
fn the_first_user_of_an_old_database_cannot_be_removed() {
    let disks = new(|db| before_permissions(db, "ana"));
    let db = disks.open();
    let is_administrator = |e| matches!(e, UserError::IsAdministrator);
    assert!(remove_user(&db, "ana").err().is_some_and(is_administrator));
    create_user(&db, "bia", "x").unwrap();
    assert!(remove_user(&db, "ana").err().is_some_and(is_administrator));
    remove_user(&db, "bia").unwrap();
    assert!(remove_user(&db, "ana").err().is_some_and(is_administrator));
}

#[test]
fn losing_the_record_of_a_removal_stops_everything() {
    let disks = with_bia();
    let db = disks.open();
    remove_user(&db, "bia").unwrap();
    create_user(&db, "bia", "new").unwrap();
    let last = counts(&db).0 - 1;
    delete(&db, last);
    assert!(Permissions::load(&db).is_err());
    delete(&db, last - 1);
    assert!(Permissions::load(&db).is_err());
}

/// Runs a command that fails at each write and each sync, and gives what is left after
/// a crash, until it is not cut.
fn each_cut(
    disks: &Disks,
    run: impl Fn(&Db<Disk>) -> Result<(), UserError>,
    mut check: impl FnMut(Disks, bool),
) {
    let mut rng = Rng(11);
    for by_sync in [false, true] {
        for n in 0.. {
            let disks = disks.copy();
            let db = disks.open();
            match by_sync {
                true => disks.log.fail_sync_after(n),
                false => disks.log.fail_write_after(n),
            }
            let done = run(&db).is_ok();
            let crashed = disks.crash(&mut rng);
            drop(db);
            check(crashed, done);
            if done {
                break;
            }
        }
    }
}

/// Also when creating the user again is interrupted too.
#[test]
fn a_crash_never_leaves_a_name_with_old_access_or_password() {
    let disks = with_bia();
    let remove = |db: &Db<Disk>| remove_user(db, "bia");
    assert!(cut_everywhere(&disks, remove, |_| false) > 0);

    let before = counts(&disks.copy().open()).0;
    let (mut kept, mut half) = (0, 0);
    each_cut(&disks, remove, |crashed, done| {
        // Without reading anything first, which would finish the removal.
        let db = crashed.open();
        let recorded = counts(&db).0 == before + 1;
        let users = db.namespace(b"\0users").unwrap().unwrap();
        let stored = users.get(b"bia").unwrap().is_some();
        assert!(recorded || stored, "removed without a record");
        half += u32::from(recorded && stored);
        db.close().unwrap();
        if !recorded {
            assert!(!done);
            kept += 1;
            return;
        }
        let create = |db: &Db<Disk>| create_user(db, "bia", "new");
        each_cut(&crashed, create, |crashed, done| {
            let db = crashed.open();
            let users = Users::load(&db).unwrap();
            assert!(users.verify("bia", "old").is_none());
            match users.verify("bia", "new") {
                Some(access) => assert!(allows_nothing(&access)),
                None => {
                    assert!(!done);
                    create(&db).unwrap();
                }
            }
            assert!(list_users(&db).unwrap()[1].access.is_empty());
        });
    });
    assert!(kept > 0 && half > 0, "{kept} {half}");
}

/// Without room to finish a removal, the user is out all the same.
#[test]
fn a_removal_that_cannot_be_finished_still_holds() {
    let disks = with_bia();
    let db = disks.open();
    let mut permissions = Permissions::load(&db).unwrap();
    permissions.record(&db, "bia", Action::RemoveUser).unwrap();
    db.close().unwrap();
    let mut options = Options::default();
    options.cache_pages = 256;
    options.reserve = 1 << 60;
    disks.data.set_free_space(Some(1 << 30));
    let db = Db::open_in(disks.data.clone(), disks.log.clone(), options).unwrap();
    assert!(Users::load(&db).unwrap().verify("bia", "old").is_none());
    assert_eq!(list_users(&db).unwrap().len(), 1);
    assert!(create_user(&db, "bia", "new").is_err());
    let users = db.namespace(b"\0users").unwrap().unwrap();
    assert!(users.get(b"bia").unwrap().is_some());
    drop(db);
    disks.data.set_free_space(None);
    assert_eq!(state(&disks).0.len(), 1);
}

/// Random commands over users, some cut by a failure of the disk and a crash. Each one
/// happened entirely or not at all, except a new password: it can also leave the user
/// out, and then the listing says so.
#[test]
fn random_users_match_a_simple_model() {
    const USERS: [&str; 2] = ["bia", "eva"];
    const PASSWORDS: [&str; 2] = ["one", "two"];
    /// Password, if one works, and rights in `app`.
    type Model = [Option<(Option<usize>, Rights)>; 2];
    let matches = |db: &Db<Disk>, model: &Model| {
        let users = Users::load(db).unwrap();
        let listed = list_users(db).unwrap();
        USERS.iter().zip(model).all(|(user, expected)| {
            let listed = listed.iter().find(|listed| listed.name == *user);
            let mut tries = PASSWORDS.iter().enumerate();
            let found = tries.find_map(|(n, p)| Some((n, users.verify(user, p)?)));
            match (expected, found) {
                (None, None) => listed.is_none(),
                (Some((None, rights)), None) => listed.is_some_and(|user| {
                    let found = user.access.get(&b"app"[..]).copied();
                    !user.has_current_password && found.unwrap_or_default() == *rights
                }),
                (Some((Some(password), rights)), Some((found, access))) => {
                    listed.is_some_and(|user| user.has_current_password)
                        && *password == found
                        && access.allows(b"app", READ_ONLY) == rights.read
                        && access.allows(b"app", WRITE_ONLY) == rights.write
                }
                _ => false,
            }
        })
    };
    let (mut cuts, mut done, mut halves) = (0, 0, 0);
    for seed in 0..2 {
        let mut rng = Rng(seed + 100);
        let mut disks = new(|db| create_user(db, "ana", "x").unwrap());
        let mut db = disks.open();
        let mut model = Model::default();
        for step in 0..45 {
            let (user, password) = (rng.below(2), rng.below(2));
            let mut next = model;
            let had = model[user];
            if rng.below(3) == 0 {
                match rng.coin() {
                    true => disks.log.fail_sync_after(rng.below(5)),
                    false => disks.log.fail_write_after(rng.below(5)),
                }
            }
            let name = USERS[user];
            let mut half = None;
            let result = match rng.below(5) {
                0 | 1 if had.is_none() => {
                    next[user] = Some((Some(password), NONE));
                    create_user(&db, name, PASSWORDS[password])
                }
                0 => {
                    next[user] = None;
                    remove_user(&db, name)
                }
                1 | 2 => {
                    next[user] = had.map(|(_, rights)| (Some(password), rights));
                    half = had.map(|(_, rights)| (None, rights));
                    set_password(&db, name, PASSWORDS[password])
                }
                _ => {
                    next[user] = had.map(|(password, _)| (password, BOTH));
                    grant(&db, name, b"app", BOTH).map(drop)
                }
            };
            match result {
                Ok(()) => {
                    done += 1;
                    model = next;
                    half = None;
                }
                Err(UserError::NoSuchUser) => assert!(had.is_none()),
                Err(_) => cuts += 1,
            }
            // Also takes away a failure that did not happen yet.
            let crashed = disks.crash(&mut rng);
            drop(db);
            disks = crashed;
            db = disks.open();
            if !matches(&db, &model) && half.is_some() && !matches(&db, &next) {
                next[user] = half;
                halves += 1;
            }
            if !matches(&db, &model) {
                assert!(matches(&db, &next), "seed {seed}, step {step}");
                model = next;
            }
        }
    }
    assert!(
        cuts > 5 && done > 30 && halves > 0,
        "{cuts} {done} {halves}"
    );
}

/// Two crashes in a row, each at any write or sync of the log, starting without any
/// user. The database always opens, and the access is one that the commands explain.
#[test]
fn two_crashes_in_a_row_never_lock_the_database() {
    type Command = fn(&Db<Disk>) -> Result<(), UserError>;
    let commands: [Command; 4] = [
        |db| match create_user(db, "ana", "x") {
            // The crash came after the end of it.
            Err(UserError::AlreadyExists) => Ok(()),
            result => result,
        },
        |db| grant(db, "ana", b"app", BOTH).map(drop),
        |db| revoke(db, "ana", b"app", WRITE_ONLY).map(drop),
        |db| revoke(db, "ana", b"app", READ_ONLY).map(drop),
    ];
    let rights = |db: &Db<Disk>| {
        let access = Permissions::load(db).unwrap().take("ana");
        let (read, write) = (
            access.allows(b"app", READ_ONLY),
            access.allows(b"app", WRITE_ONLY),
        );
        (read, write)
    };
    // After each command, from before the first one.
    let steps = [
        (false, false),
        (false, false),
        (true, true),
        (true, false),
        (false, false),
    ];
    let mut start = new(|_| ());
    let mut rng = Rng(11);
    let mut crashes = 0;
    for (step, command) in commands.into_iter().enumerate() {
        let cut = |disks: &Disks, by_sync: bool, n: usize, rng: &mut Rng| {
            let db = disks.open();
            match by_sync {
                true => disks.log.fail_sync_after(n),
                false => disks.log.fail_write_after(n),
            }
            let result = Permissions::load(&db).map(drop).and_then(|()| command(&db));
            let crashed = disks.crash(rng);
            drop(db);
            let db = crashed.open();
            let found = rights(&db);
            match result {
                Ok(()) => assert_eq!(found, steps[step + 1]),
                Err(_) => assert!(found == steps[step] || found == steps[step + 1]),
            }
            drop(db);
            (result.is_ok(), crashed)
        };
        // Without loading in between, which would already fix the count.
        let raw_cut = |disks: &Disks, by_sync: bool, n: usize, rng: &mut Rng| {
            let db = disks.open();
            match by_sync {
                true => disks.log.fail_sync_after(n),
                false => disks.log.fail_write_after(n),
            }
            let result = command(&db);
            let crashed = disks.crash(rng);
            drop(db);
            (result.is_ok(), crashed)
        };
        for first_by_sync in [false, true] {
            for first in 0.. {
                let (finished, once) = raw_cut(&start.copy(), first_by_sync, first, &mut rng);
                for second_by_sync in [false, true] {
                    for second in 0.. {
                        let (done, _) = cut(&once.copy(), second_by_sync, second, &mut rng);
                        crashes += 1;
                        if done {
                            break;
                        }
                    }
                }
                if finished {
                    break;
                }
            }
        }
        let db = start.open();
        command(&db).unwrap();
        db.close().unwrap();
        start = start.copy();
    }
    assert!(crashes > 100, "{crashes}");
}

/// The count can be wrong in many ways, and only one of them is a normal crash.
#[test]
fn a_count_that_does_not_match_is_refused() {
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        grant(db, "ana", b"app", BOTH).unwrap();
        grant(db, "ana", b"other", READ_ONLY).unwrap();
        revoke(db, "ana", b"app", BOTH).unwrap();
    });
    for count in [0, 1, 2, 3, 6, 7, u64::MAX] {
        let disks = disks.copy();
        let db = disks.open();
        let counts = db.namespace(COUNT).unwrap().unwrap();
        counts.put(COUNT_KEY, &count.to_le_bytes()).unwrap();
        assert!(Users::load(&db).is_err(), "{count}");
        assert!(list_changes(&db).is_err(), "{count}");
        assert!(create_user(&db, "bia", "x").is_err(), "{count}");
    }
    let db = disks.open();
    let counts = db.namespace(COUNT).unwrap().unwrap();
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    for strange in [&b""[..], &[4; 7], &[0; 9]] {
        counts.put(COUNT_KEY, strange).unwrap();
        assert!(Users::load(&db).is_err());
    }
    counts.delete(COUNT_KEY).unwrap();
    assert!(Users::load(&db).is_err());
    // One behind is a crash. Once seen, the change cannot be lost anymore.
    counts.put(COUNT_KEY, &4_u64.to_le_bytes()).unwrap();
    assert!(
        !Permissions::load(&db)
            .unwrap()
            .take("ana")
            .allows(b"app", READ_ONLY)
    );
    let count = counts.get(COUNT_KEY).unwrap();
    assert_eq!(count.as_deref(), Some(&5_u64.to_le_bytes()[..]));
    changes.delete(&4_u64.to_be_bytes()).unwrap();
    assert!(Users::load(&db).is_err());
}

/// The server starts with a disk that is too full to fix the count, and applies the
/// change that it did not count. The next one is refused until there is space.
#[test]
fn a_full_disk_does_not_stop_the_start_when_the_count_is_behind() {
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        grant(db, "ana", b"app", BOTH).unwrap();
        revoke(db, "ana", b"app", WRITE_ONLY).unwrap();
        let counts = db.namespace(COUNT).unwrap().unwrap();
        counts.put(COUNT_KEY, &3_u64.to_le_bytes()).unwrap();
    });
    let mut options = Options::default();
    options.cache_pages = 256;
    options.reserve = 1 << 60;
    disks.data.set_free_space(Some(1 << 30));
    let db = Db::open_in(disks.data.clone(), disks.log.clone(), options).unwrap();
    let users = Users::load(&db).unwrap();
    let access = users.verify("ana", "x").unwrap();
    assert!(access.allows(b"app", READ_ONLY) && !access.allows(b"app", WRITE_ONLY));
    for result in [
        grant(&db, "ana", b"app", BOTH),
        revoke(&db, "ana", b"app", READ_ONLY),
    ] {
        assert!(matches!(result, Err(UserError::Storage(Error::DiskFull))));
    }
    assert_eq!(list_changes(&db).unwrap().len(), 4);
    drop(db);
    disks.data.set_free_space(None);
    let db = disks.open();
    assert!(revoke(&db, "ana", b"app", READ_ONLY).unwrap());
    assert_eq!(list_changes(&db).unwrap().len(), 5);
    let access = Permissions::load(&db).unwrap().take("ana");
    assert!(!access.allows(b"app", READ_ONLY));
}

/// Even with only one change: its count was there before it.
#[test]
fn a_first_change_without_any_count_is_refused() {
    let disks = new(|db| {
        create_user(db, "ana", "x").unwrap();
        let counts = db.namespace(COUNT).unwrap().unwrap();
        counts.delete(COUNT_KEY).unwrap();
    });
    let db = disks.open();
    assert!(
        db.namespace(CHANGES)
            .unwrap()
            .unwrap()
            .get(&[0; 8])
            .unwrap()
            .is_some()
    );
    assert!(Users::load(&db).is_err());
    assert!(create_user(&db, "bia", "x").is_err());
}

/// Adds a change without asking whether it is possible.
fn forge(db: &Db<Disk>, user: &str, action: Action) {
    let changes = create_internal(db, CHANGES).unwrap();
    let all = changes.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
    let number = all.unwrap().items.len() as u64;
    let user = user.into();
    let change = Change {
        user,
        ..change(action)
    };
    changes
        .put(&number.to_be_bytes(), &change.encode(number))
        .unwrap();
    let counts = create_internal(db, COUNT).unwrap();
    counts.put(COUNT_KEY, &(number + 1).to_le_bytes()).unwrap();
}

/// Each one is well formed, but no command writes it after the others. Nothing is
/// deleted because of them.
#[test]
fn changes_that_no_command_makes_are_refused() {
    use Action::{CreateUser, Grant, MakeAdministrator, RemoveUser, Revoke, SetPassword};
    use Action::{NamespaceRemoved, RemoveNamespace};
    let app = || b"app".to_vec();
    let cases = [
        vec![("ana", RemoveUser)],
        vec![("ana", CreateUser)],
        vec![("ana", MakeAdministrator)],
        vec![("bia", MakeAdministrator)],
        vec![("bia", CreateUser)],
        vec![("eva", RemoveUser)],
        vec![("eva", SetPassword)],
        vec![("eva", Grant(app(), BOTH))],
        vec![("eva", Revoke(app(), BOTH))],
        // The first one is possible, and still has no effect.
        vec![("bia", RemoveUser), ("bia", RemoveUser)],
        vec![("bia", RemoveUser), ("bia", SetPassword)],
        vec![("bia", RemoveUser), ("bia", Grant(app(), BOTH))],
        vec![("bia", RemoveUser), ("bia", Revoke(app(), BOTH))],
        vec![("bia", RemoveUser), ("bia", MakeAdministrator)],
        vec![("bia", RemoveUser), ("ana", RemoveUser)],
        vec![("", NamespaceRemoved(app()))],
        vec![("", RemoveNamespace(app())), ("", RemoveNamespace(app()))],
        vec![("", RemoveNamespace(app())), ("bia", Grant(app(), BOTH))],
        vec![("", RemoveNamespace(app())), ("bia", Revoke(app(), BOTH))],
        vec![
            ("", RemoveNamespace(app())),
            ("", NamespaceRemoved(b"other".into())),
        ],
        // A command would have found this user, who is not stored.
        vec![
            ("bia", RemoveUser),
            ("eva", CreateUser),
            ("eva", SetPassword),
        ],
    ];
    let whole = with_bia();
    for case in cases {
        // Also as if a crash came before the last one was counted.
        for is_counted in [true, false] {
            let disks = whole.copy();
            let db = disks.open();
            for (user, action) in case.clone() {
                forge(&db, user, action);
            }
            if !is_counted {
                set_count(&db, 5 + case.len() as u64 - 1);
            }
            let unreadable = |e| matches!(e, UserError::UnreadableAccess);
            assert!(Users::load(&db).err().is_some_and(unreadable), "{case:?}");
            assert!(list_users(&db).err().is_some_and(unreadable), "{case:?}");
            assert!(list_changes(&db).err().is_some_and(unreadable), "{case:?}");
            assert!(remove_user(&db, "bia").err().is_some_and(unreadable));
            assert!(create_user(&db, "leo", "x").err().is_some_and(unreadable));
            let users = db.namespace(b"\0users").unwrap().unwrap();
            for user in [&b"ana"[..], b"bia"] {
                assert!(users.get(user).unwrap().is_some(), "{case:?}");
            }
            assert!(db.namespace(b"app").unwrap().is_some(), "{case:?}");
        }
    }
}

/// The first versions with permissions did not record who was created.
#[test]
fn old_databases_have_users_without_a_record() {
    let works = |db: &Db<Disk>| {
        let users = list_users(db).unwrap();
        let roles: Vec<_> = users
            .iter()
            .map(|u| (&u.name[..], u.administrator))
            .collect();
        assert_eq!(roles, [("ana", true), ("bia", false), ("eva", false)]);
        set_password(db, "bia", "y").unwrap();
        grant(db, "eva", b"other", BOTH).unwrap();
        remove_user(db, "eva").unwrap();
        remove_user(db, "bia").unwrap();
        create_user(db, "eva", "z").unwrap();
        create_user(db, "leo", "z").unwrap();
        set_password(db, "ana", "y").unwrap();
        Permissions::load(db).unwrap();
        assert_eq!(list_users(db).unwrap().len(), 3);
    };
    for with_grants in [true, false] {
        new(|db| {
            for user in ["ana", "bia", "eva"] {
                before_permissions(db, user);
            }
            forge(db, "ana", Action::MakeAdministrator);
            if with_grants {
                forge(db, "bia", Action::Grant(b"app".into(), BOTH));
                forge(db, "ana", Action::Grant(b"app".into(), BOTH));
                forge(db, "bia", Action::Revoke(b"app".into(), BOTH));
            }
            works(db);
        });
    }
    // The only user got access before there was a record of the administrator.
    new(|db| {
        before_permissions(db, "ana");
        grant(db, "ana", b"app", BOTH).unwrap();
        create_user(db, "bia", "x").unwrap();
        create_user(db, "eva", "x").unwrap();
        works(db);
    });
}

/// The first user was recorded and not stored, and then another one was the first.
#[test]
fn an_interrupted_first_user_does_not_lock_the_database() {
    for created in [false, true] {
        new(|db| {
            let mut permissions = Permissions::load(db).unwrap();
            permissions.set_administrator(db, "ana").unwrap();
            if created {
                permissions.record(db, "ana", Action::CreateUser).unwrap();
            }
            create_user(db, "bia", "x").unwrap();
            create_user(db, "ana", "x").unwrap();
            grant(db, "ana", b"app", BOTH).unwrap();
            remove_user(db, "ana").unwrap();
            let users = list_users(db).unwrap();
            assert_eq!(users.len(), 1);
            assert!(users[0].administrator && users[0].name == "bia");
        });
    }
}

/// The disk was too full to finish a removal when the changes were read, and has space
/// again when the name is used. A crash then does not bring the old password back.
#[test]
fn space_that_comes_back_does_not_bring_an_old_password() {
    let whole = with_bia();
    let db = whole.open();
    let mut permissions = Permissions::load(&db).unwrap();
    permissions.record(&db, "bia", Action::RemoveUser).unwrap();
    db.close().unwrap();
    let hash = new_hash("new").unwrap();
    let mut rng = Rng(5);
    let mut interrupted = 0;
    for n in 0.. {
        let disks = whole.copy();
        let mut options = Options::default();
        options.cache_pages = 256;
        disks.data.set_free_space(Some(0));
        let db = Db::open_in(disks.data.clone(), disks.log.clone(), options).unwrap();
        let permissions = Permissions::load(&db).unwrap();
        let users = db.namespace(b"\0users").unwrap().unwrap();
        assert!(
            users.get(b"bia").unwrap().is_some(),
            "the disk was not full"
        );
        disks.data.set_free_space(None);
        disks.log.fail_write_after(n);
        let done = store_new_user(&db, permissions, "bia", &hash).is_ok();
        let crashed = disks.crash(&mut rng);
        drop(db);
        let db = crashed.open();
        let created = list_changes(&db).unwrap().last().unwrap().action == Action::CreateUser;
        let users = Users::load(&db).unwrap();
        assert!(users.verify("bia", "old").is_none(), "after {n} writes");
        let is_new = users.verify("bia", "new").is_some();
        interrupted += u32::from(created && !is_new);
        if done {
            assert!(is_new);
            break;
        }
    }
    assert!(interrupted > 0);
}

/// `bia` can use both namespaces, and `app` takes many pages.
fn with_data() -> Disks {
    let disks = with_bia();
    let db = disks.open();
    grant(&db, "ana", b"app", READ_ONLY).unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    for n in 0..60_u8 {
        app.put(&[n; 300], &[n; 3000]).unwrap();
    }
    let other = db.namespace(b"other").unwrap().unwrap();
    other.put(b"key", b"kept").unwrap();
    db.close().unwrap();
    disks
}

#[test]
fn a_removed_namespace_leaves_nothing_to_another_with_the_same_name() {
    let disks = with_data();
    let db = disks.open();
    let before = list_changes(&db).unwrap();
    let internal = |e| matches!(e, UserError::InternalNamespace);
    let missing = |e| matches!(e, UserError::NoSuchNamespace);
    for name in [CHANGES, COUNT, b"\0users", b"\0new"] {
        assert!(remove_namespace(&db, name).err().is_some_and(internal));
    }
    for name in [&b""[..], b"App", b"ap", &[b'x'; MAX_NAME + 1]] {
        assert!(remove_namespace(&db, name).err().is_some_and(missing));
    }
    assert_eq!(list_changes(&db).unwrap(), before);

    remove_namespace(&db, b"app").unwrap();
    assert!(remove_namespace(&db, b"app").err().is_some_and(missing));
    assert!(grant(&db, "bia", b"app", BOTH).err().is_some_and(missing));
    assert_eq!(list_namespaces(&db).unwrap(), [b"other".to_vec()]);
    create_namespace(&db, b"app").unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    assert!(app.get(&[1; 300]).unwrap().is_none());
    for user in ["ana", "bia"] {
        assert_eq!(rights_of(&db, user, b"app"), NONE);
    }
    // The other one did not change.
    assert_eq!(rights_of(&db, "bia", b"other"), READ_ONLY);
    let other = db.namespace(b"other").unwrap().unwrap();
    assert_eq!(other.get(b"key").unwrap().as_deref(), Some(&b"kept"[..]));

    let after = list_changes(&db).unwrap();
    assert_eq!(after[..before.len()], before);
    let new: Vec<_> = after[before.len()..]
        .iter()
        .map(|change| (&change.user[..], change.by.as_deref(), &change.action))
        .collect();
    let name = || b"app".to_vec();
    let expected = [
        Action::RemoveNamespace(name()),
        Action::NamespaceRemoved(name()),
    ];
    assert_eq!(new, expected.each_ref().map(|action| ("", None, action)));

    // The new one works, and no later opening takes it for the old one.
    grant(&db, "bia", b"app", READ_ONLY).unwrap();
    app.put(b"key", b"new").unwrap();
    drop((app, other));
    db.close().unwrap();
    let db = disks.open();
    assert_eq!(rights_of(&db, "bia", b"app"), READ_ONLY);
    let app = db.namespace(b"app").unwrap().unwrap();
    assert_eq!(app.get(b"key").unwrap().as_deref(), Some(&b"new"[..]));
}

/// The storage frees the pages of a removed namespace in the background.
fn wait_until_freed(db: &Db<Disk>, pages: u64) {
    let start = Instant::now();
    loop {
        let report = db.verify_shared().unwrap();
        assert_eq!(report.leaked, 0);
        if report.pages <= pages {
            return;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{report:?}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Either everything is there, or there is no data and no access. What is created
/// afterwards stays, and the pages are freed.
#[test]
fn a_crash_never_leaves_a_name_with_old_access_or_data() {
    let disks = with_data();
    let (mut whole, mut finished) = (0, 0);
    let remove = |db: &Db<Disk>| remove_namespace(db, b"app");
    each_cut(&disks, remove, |crashed, done| {
        let db = crashed.open();
        // As the next opening finds it, before anything reads the changes.
        let was_stored = db.namespace(b"app").unwrap().is_some();
        let removals = |db: &Db<Disk>| {
            let changes = list_changes(db).unwrap().into_iter();
            changes
                .filter(|change| matches!(change.action, Action::RemoveNamespace(_)))
                .count()
        };
        if removals(&db) == 0 {
            assert!(!done);
            whole += 1;
            assert_eq!(rights_of(&db, "bia", b"app"), BOTH);
            assert_eq!(rights_of(&db, "ana", b"app"), READ_ONLY);
            let app = db.namespace(b"app").unwrap().unwrap();
            for n in 0..60_u8 {
                assert_eq!(app.get(&[n; 300]).unwrap(), Some(vec![n; 3000]));
            }
            return;
        }
        finished += u32::from(was_stored);
        assert_eq!(list_namespaces(&db).unwrap(), [b"other".to_vec()]);
        create_namespace(&db, b"app").unwrap();
        for user in ["ana", "bia"] {
            assert_eq!(rights_of(&db, user, b"app"), NONE);
        }
        let app = db.namespace(b"app").unwrap().unwrap();
        assert!(app.get(&[1; 300]).unwrap().is_none());
        app.put(b"key", b"new").unwrap();
        drop(app);
        db.close().unwrap();
        let db = crashed.open();
        assert_eq!(removals(&db), 1);
        assert_eq!(rights_of(&db, "bia", b"other"), READ_ONLY);
        let app = db.namespace(b"app").unwrap().unwrap();
        assert_eq!(app.get(b"key").unwrap().as_deref(), Some(&b"new"[..]));
        wait_until_freed(&db, 12);
    });
    // Each case happened.
    assert!(whole > 0 && finished > 0, "{whole} {finished}");
}

/// The removal is recorded, and there is no space to finish it until later.
#[test]
fn a_namespace_that_cannot_be_removed_yet_is_already_out() {
    for was_detached in [false, true] {
        let disks = with_data();
        let db = disks.open();
        let mut permissions = Permissions::load(&db).unwrap();
        let removal = Action::RemoveNamespace(b"app".into());
        permissions.record(&db, "", removal).unwrap();
        if was_detached {
            db.remove_namespace(b"app").unwrap();
        }
        db.close().unwrap();
        disks.data.set_free_space(Some(0));
        let mut options = Options::default();
        options.cache_pages = 256;
        let db = Db::open_in(disks.data.clone(), disks.log.clone(), options).unwrap();
        assert_eq!(rights_of(&db, "bia", b"app"), NONE);
        let is_full = |e| matches!(e, UserError::Storage(Error::DiskFull));
        let missing = |e| matches!(e, UserError::NoSuchNamespace);
        assert!(grant(&db, "bia", b"app", BOTH).err().is_some_and(missing));
        // Without this, someone could write to what is about to be removed.
        assert!(create_namespace(&db, b"app").err().is_some_and(is_full));
        assert!(finish_removals(&db).err().is_some_and(is_full));
        assert!(list_namespaces(&db).err().is_some_and(is_full));
        disks.data.set_free_space(None);
        create_namespace(&db, b"app").unwrap();
        let app = db.namespace(b"app").unwrap().unwrap();
        app.put(b"key", b"new").unwrap();
        drop(app);
        db.close().unwrap();
        let db = disks.open();
        assert_eq!(rights_of(&db, "bia", b"app"), NONE);
        let app = db.namespace(b"app").unwrap().unwrap();
        assert_eq!(app.get(b"key").unwrap().as_deref(), Some(&b"new"[..]));
    }
}

/// A program that uses the storage directly can remove a namespace without a record.
#[test]
fn a_namespace_removed_without_a_record_gives_no_access_when_created_again() {
    let disks = with_data();
    let db = disks.open();
    db.remove_namespace(b"app").unwrap();
    create_namespace(&db, b"app").unwrap();
    assert_eq!(rights_of(&db, "bia", b"app"), NONE);
    assert_eq!(rights_of(&db, "bia", b"other"), READ_ONLY);
}

/// The creation of `ana` stops before she is stored. A version from before permissions
/// sees no user, and creates `zed`.
#[test]
fn nothing_changes_while_the_administrator_is_missing() {
    for created in [false, true] {
        let disks = new(|db| {
            let mut permissions = Permissions::load(db).unwrap();
            permissions.set_administrator(db, "ana").unwrap();
            if created {
                permissions.record(db, "ana", Action::CreateUser).unwrap();
            }
            before_permissions(db, "zed");
        });
        let db = disks.open();
        let before = (list_changes(&db).unwrap(), counts(&db));
        let refused = [
            create_user(&db, "bob", "x"),
            remove_user(&db, "zed"),
            set_password(&db, "zed", "y"),
            grant(&db, "zed", b"app", BOTH).map(|_| ()),
        ];
        for result in refused {
            let e = result.expect_err("it was accepted");
            let expected = matches!(e, UserError::AdministratorMissing);
            assert!(expected, "{e}");
        }
        assert!(!revoke(&db, "zed", b"app", BOTH).unwrap());
        assert_eq!((list_changes(&db).unwrap(), counts(&db)), before);
        assert_eq!(list_users(&db).unwrap().len(), 1);
        // This says nothing about who exists.
        remove_namespace(&db, b"other").unwrap();
        db.close().unwrap();

        // What it asks for works, even if it is interrupted too.
        let finish = |db: &Db<Disk>| create_user(db, "ana", "x");
        each_cut(&disks, finish, |crashed, _| {
            let db = crashed.open();
            if list_users(&db).unwrap().len() == 1 {
                create_user(&db, "ana", "x").unwrap();
            }
            set_password(&db, "zed", "y").unwrap();
            grant(&db, "zed", b"app", BOTH).unwrap();
            create_user(&db, "bob", "x").unwrap();
            remove_user(&db, "zed").unwrap();
            db.close().unwrap();
            let db = crashed.open();
            let users = list_users(&db).unwrap();
            let roles: Vec<_> = users
                .iter()
                .map(|u| (&u.name[..], u.administrator))
                .collect();
            assert_eq!(roles, [("ana", true), ("bob", false)]);
        });
    }
}

/// What each version does to create a user, up to the last write.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Version {
    /// Only the first user, and no changes at all.
    Login,
    /// Records who is the administrator, and not who was created.
    FirstPermissions,
    Now,
}

fn create_with(version: Version, db: &Db<Disk>, user: &str, hash: &str) -> Result<(), UserError> {
    let permissions = Permissions::load(db)?;
    let names = user_names(db, &permissions)?;
    if names.iter().any(|name| name == user) {
        return Err(UserError::AlreadyExists);
    }
    match (version, &names[..]) {
        (Version::Now, _) => return store_new_user(db, permissions, user, hash),
        (Version::Login, []) => {}
        (Version::Login, _) => return Err(UserError::AlreadyExists),
        (Version::FirstPermissions, names) => {
            let first = match names {
                [] => Some(user),
                [only] if !permissions.has_administrator() => Some(&only[..]),
                _ => None,
            };
            if let Some(first) = first {
                let mut permissions = permissions;
                permissions.set_administrator(db, first)?;
            }
        }
    }
    let record = [&[1], hash.as_bytes()].concat();
    Ok(create_internal(db, b"\0users")?.put(user.as_bytes(), &record)?)
}

/// Databases made by every version that had users, moved to the next version at some
/// moment, with failures, crashes and full disks all along. None of them is ever
/// refused, and each command happened entirely or not at all.
#[test]
fn no_database_of_any_version_is_refused() {
    const USERS: [&str; 4] = ["ana", "bia", "eva", "leo"];
    const SPACES: [&[u8]; 2] = [b"app", b"other"];
    /// Number of the password, and what was granted.
    type Model = BTreeMap<&'static str, (u64, [Rights; 2])>;
    let password = |n: u64| format!("password {n:08}");
    let found = |db: &Db<Disk>, context: &str| -> Model {
        let users = list_users(db).unwrap_or_else(|e| panic!("{context}: {e}"));
        let stored = db.namespace(b"\0users").unwrap();
        let administrators = users.iter().filter(|user| user.administrator).count();
        assert_eq!(administrators, users.len().min(1), "{context}");
        let model = users.iter().map(|user| {
            let name = USERS.into_iter().find(|name| *name == user.name).unwrap();
            let stored = stored.as_ref().unwrap().get(name.as_bytes()).unwrap();
            let stored = String::from_utf8(stored.unwrap()).unwrap();
            let number = stored[stored.len() - 8..].parse().unwrap();
            let rights = SPACES.map(|space| user.access.get(space).copied().unwrap_or_default());
            (name, (number, rights))
        });
        model.collect()
    };
    let left_out = |db: &Db<Disk>| -> Vec<String> {
        let users = list_users(db).unwrap().into_iter();
        let users = users.filter(|user| !user.has_current_password);
        users.map(|user| user.name).collect()
    };
    let (mut cut, mut full, mut removed, mut halves) = (0, 0, 0, 0);
    for seed in 0..80 {
        let mut rng = Rng(seed);
        let mut disks = new(|_| ());
        let mut model = Model::new();
        let mut version = [Version::Login, Version::FirstPermissions][rng.below(2)];
        for step in 0..60u64 {
            version = match (version, rng.below(12)) {
                (Version::Login, 0..3) => Version::FirstPermissions,
                (Version::FirstPermissions, 0) => Version::Now,
                _ => version,
            };
            let user = USERS[rng.below(4)];
            let space = rng.below(2);
            let rights = [READ_ONLY, WRITE_ONLY, BOTH][rng.below(3)];
            let context = format!("seed {seed}, step {step}, {version:?}, {user}");
            let is_full = rng.below(8) == 0;
            disks.data.set_free_space(is_full.then_some(0));
            disks.log.heal();
            let db = disks.open();
            if rng.below(3) == 0 {
                match rng.coin() {
                    true => disks.log.fail_sync_after(rng.below(6)),
                    false => disks.log.fail_write_after(rng.below(6)),
                }
            }
            let had = model.get(user).copied();
            let were_out = left_out(&db);
            let mut next = model.clone();
            let kind = rng.below(9);
            let result = match (version, kind) {
                (_, 0..3) => {
                    next.entry(user).or_insert((step, [NONE; 2]));
                    create_with(version, &db, user, &password(step))
                }
                (Version::Login, _) => continue,
                (_, 3 | 4) => {
                    next.entry(user)
                        .and_modify(|had| had.1[space] = had.1[space].with(rights));
                    grant(&db, user, SPACES[space], rights).map(drop)
                }
                (_, 5) => {
                    next.entry(user)
                        .and_modify(|had| had.1[space] = had.1[space].without(rights));
                    revoke(&db, user, SPACES[space], rights).map(drop)
                }
                (_, 6) => {
                    next.entry(user).and_modify(|had| had.0 = step);
                    Permissions::load(&db).and_then(|mut permissions| {
                        if !user_exists(&db, user, &permissions)? {
                            return Err(UserError::NoSuchUser);
                        }
                        // The first version replaced it without a record.
                        let record = match version {
                            Version::Now => {
                                permissions.number_passwords(&db)?;
                                let number = permissions.record(&db, user, Action::SetPassword)?;
                                encode(number, &password(step))
                            }
                            _ => [&[1], password(step).as_bytes()].concat(),
                        };
                        let users = create_internal(&db, b"\0users")?;
                        Ok(users.put(user.as_bytes(), &record)?)
                    })
                }
                (Version::FirstPermissions, _) => continue,
                (Version::Now, _) => {
                    next.remove(user);
                    remove_user(&db, user)
                }
            };
            match &result {
                Ok(()) => {
                    removed += u32::from(next.len() < model.len());
                    model = next.clone();
                }
                Err(UserError::AlreadyExists) => {
                    assert!(had.is_some() || version == Version::Login, "{context}");
                    next = model.clone();
                }
                Err(UserError::NoSuchUser) => assert!(had.is_none(), "{context}"),
                Err(UserError::IsAdministrator) => next = model.clone(),
                Err(UserError::Storage(Error::DiskFull)) => full += 1,
                Err(UserError::Storage(_)) => cut += 1,
                Err(e) => panic!("{context}: {e}"),
            }
            // The power goes out for both at once, although they are copied in turns.
            for disk in [&disks.log, &disks.data] {
                disk.fail_write_after(0);
                disk.fail_sync_after(0);
            }
            let crashed = disks.crash(&mut rng);
            drop(db);
            disks = crashed;
            let db = disks.open();
            let now = found(&db, &context);
            assert!(now == model || now == next, "{context}: {now:?}");
            // Only a change of the password that did not end leaves its user out.
            let is_half = version == Version::Now && kind == 6 && result.is_err();
            for name in left_out(&db) {
                if name == user && kind == 6 {
                    assert!(is_half, "{context}");
                }
                if !were_out.contains(&name) {
                    assert!(is_half && name == user, "{context}, {name}");
                    halves += 1;
                }
            }
            model = now;
        }
    }
    assert!(
        cut > 100 && full > 20 && removed > 50 && halves > 5,
        "{cut} {full} {removed} {halves}"
    );
}

/// Without a record of the administrator, there is only one user, from before
/// permissions.
#[test]
fn impossible_changes_before_an_administrator_are_refused() {
    let grant = || ("ana", Action::Grant(b"app".into(), BOTH));
    let cases = [
        vec![("bia", Action::CreateUser)],
        vec![grant(), ("ana", Action::RemoveUser)],
        vec![grant(), ("bia", Action::MakeAdministrator)],
    ];
    for case in cases {
        new(|db| {
            before_permissions(db, "ana");
            Permissions::load(db).unwrap();
            for (user, action) in case.clone() {
                forge(db, user, action);
            }
            let result = Permissions::load(db).map(drop);
            assert!(
                matches!(result, Err(UserError::UnreadableAccess)),
                "{case:?}"
            );
        });
    }
}

/// The hash does not wait for the next opening to be deleted. If it has to, because the
/// disk is full, every command already says that there is no such user.
#[test]
fn a_removed_user_is_deleted_at_once_or_not_found() {
    let is_stored = |db: &Db<Disk>| is_stored(db, "bia").unwrap();
    let disks = with_bia();
    let db = disks.copy().open();
    remove_user(&db, "bia").unwrap();
    assert!(!is_stored(&db));

    let db = disks.open();
    let mut permissions = Permissions::load(&db).unwrap();
    permissions.record(&db, "bia", Action::RemoveUser).unwrap();
    db.close().unwrap();
    disks.data.set_free_space(Some(0));
    let db = disks.open();
    for result in [
        set_password(&db, "bia", "new"),
        remove_user(&db, "bia"),
        grant(&db, "bia", b"app", BOTH).map(drop),
        revoke(&db, "bia", b"app", BOTH).map(drop),
    ] {
        assert!(matches!(result, Err(UserError::NoSuchUser)));
    }
    assert!(is_stored(&db), "the disk was not full");
}

/// Commands of every version, in any order and cut at any moment, as long as the version
/// opens the database. None is ever refused, and there is always a way to make every
/// kind of change: at worst, the administrator has to be created first.
#[test]
fn going_back_to_an_older_version_never_locks_a_database() {
    const USERS: [&str; 3] = ["ana", "bia", "eva"];
    let record = "password";
    // On a copy, so that it changes nothing for the next steps.
    let can_change_all = |disks: &Disks, context: &str| -> bool {
        let db = disks.copy().open();
        let permissions = Permissions::load(&db).unwrap_or_else(|e| panic!("{context}: {e}"));
        let names = user_names(&db, &permissions).unwrap();
        let administrator = permissions.administrator(&names).map(String::from);
        let missing = administrator.filter(|name| !names.is_empty() && !names.contains(name));
        let works = |what: &str, result: Result<(), UserError>| {
            result.unwrap_or_else(|e| panic!("{context}, {what}: {e}"));
        };
        if let Some(name) = &missing {
            for other in names.iter().chain([&"leo".into()]) {
                let result = match other == "leo" {
                    true => create_with(Version::Now, &db, other, record),
                    false => remove_user(&db, other),
                };
                let is_told = matches!(result, Err(UserError::AdministratorMissing));
                assert!(is_told, "{context}, {other}");
            }
            works(
                "administrator",
                create_with(Version::Now, &db, name, record),
            );
        }
        works("create", create_with(Version::Now, &db, "leo", record));
        for user in list_users(&db).unwrap() {
            let name = &user.name;
            works("grant", grant(&db, name, b"other", BOTH).map(drop));
            works("revoke", revoke(&db, name, b"other", BOTH).map(drop));
            let mut permissions = Permissions::load(&db).unwrap();
            works(
                "password",
                permissions.record(&db, name, Action::SetPassword).map(drop),
            );
            if !user.administrator {
                works("remove", remove_user(&db, name));
                works("again", create_with(Version::Now, &db, name, record));
            }
        }
        works(
            "reopen",
            Users::load(&db).map(drop).or_else(|e| match e {
                // These are not real hashes.
                UserError::Unreadable => Ok(()),
                e => Err(e),
            }),
        );
        missing.is_some()
    };
    let mut missing = 0;
    for seed in 0..40 {
        let mut rng = Rng(seed);
        // Most begin with an administrator who was recorded and not stored.
        let mut disks = new(|db| {
            let mut permissions = Permissions::load(db).unwrap();
            if rng.below(4) > 0 {
                permissions.set_administrator(db, "ana").unwrap();
            }
            if rng.below(4) == 0 && permissions.has_administrator() {
                permissions.record(db, "ana", Action::CreateUser).unwrap();
            }
            create_with(Version::Login, db, USERS[rng.below(3)], record).unwrap();
        });
        let mut said = Vec::new();
        for _ in 0..4 {
            let db = disks.open();
            let user = USERS[rng.below(3)];
            // The first version with permissions refuses the kinds that came later.
            let is_old = list_changes(&db).unwrap().iter().all(|change| {
                use Action::{Grant, MakeAdministrator, Revoke};
                matches!(change.action, Grant(..) | Revoke(..) | MakeAdministrator)
            });
            let version = match rng.below(3) {
                0 => Version::Login,
                1 if is_old => Version::FirstPermissions,
                _ => Version::Now,
            };
            if rng.coin() {
                disks.log.fail_write_after(rng.below(6));
            }
            let kind = rng.below(3);
            let result = match (version, kind) {
                (_, 0 | 1) | (Version::Login, _) => create_with(version, &db, user, record),
                (Version::Now, _) => grant(&db, user, b"app", BOTH).map(drop),
                (Version::FirstPermissions, _) => {
                    disks.log.heal();
                    if is_stored(&db, user).unwrap() {
                        forge(&db, user, Action::Grant(b"app".into(), BOTH));
                    }
                    Ok(())
                }
            };
            said.push(format!("{version:?} {kind} {user} {}", result.is_ok()));
            for disk in [&disks.log, &disks.data] {
                disk.fail_write_after(0);
                disk.fail_sync_after(0);
            }
            let crashed = disks.crash(&mut rng);
            drop(db);
            disks = crashed;
            missing += u32::from(can_change_all(&disks, &format!("seed {seed}, {said:?}")));
        }
    }
    assert!(missing > 20, "{missing}");
}

/// The first version with permissions gave access to `zed` while the administrator was
/// missing, and did not look for the administrator.
#[test]
fn the_missing_administrator_can_be_created_after_others_have_access() {
    new(|db| {
        let mut permissions = Permissions::load(db).unwrap();
        permissions.set_administrator(db, "ana").unwrap();
        before_permissions(db, "zed");
        forge(db, "zed", Action::Grant(b"app".into(), BOTH));
        let result = revoke(db, "zed", b"app", BOTH);
        assert!(matches!(result, Err(UserError::AdministratorMissing)));
        create_user(db, "ana", "x").unwrap();
        assert!(revoke(db, "zed", b"app", BOTH).unwrap());
        remove_user(db, "zed").unwrap();
        Users::load(db).unwrap();
        let users = list_users(db).unwrap();
        assert!(users.len() == 1 && users[0].administrator);
    });
}

/// As above, and then the first version with permissions gives access to `zed`, which
/// proves that this user exists.
#[test]
fn an_administrator_can_be_finished_after_another_user_got_access() {
    let disks = new(|db| {
        let mut permissions = Permissions::load(db).unwrap();
        permissions.set_administrator(db, "ana").unwrap();
        before_permissions(db, "zed");
        forge(db, "zed", Action::Grant(b"app".into(), BOTH));
    });
    let db = disks.open();
    let before = (list_changes(&db).unwrap(), counts(&db));
    let refused = [
        create_user(&db, "bob", "x"),
        remove_user(&db, "zed"),
        set_password(&db, "zed", "y"),
        grant(&db, "zed", b"other", BOTH).map(|_| ()),
        revoke(&db, "zed", b"app", BOTH).map(|_| ()),
    ];
    for result in refused {
        let e = result.expect_err("it was accepted");
        assert!(matches!(e, UserError::AdministratorMissing), "{e}");
    }
    assert_eq!((list_changes(&db).unwrap(), counts(&db)), before);
    db.close().unwrap();

    let finish = |db: &Db<Disk>| create_user(db, "ana", "x");
    each_cut(&disks, finish, |crashed, _| {
        let db = crashed.open();
        if list_users(&db).unwrap().len() == 1 {
            create_user(&db, "ana", "x").unwrap();
        }
        assert_eq!(rights_of(&db, "ana", b"app"), NONE);
        assert_eq!(rights_of(&db, "zed", b"app"), BOTH);
        assert!(revoke(&db, "zed", b"app", WRITE_ONLY).unwrap());
        assert_eq!(rights_of(&db, "zed", b"app"), READ_ONLY);
        set_password(&db, "zed", "y").unwrap();
        remove_user(&db, "zed").unwrap();
        create_user(&db, "bob", "x").unwrap();
        db.close().unwrap();
        let users = list_users(&crashed.open()).unwrap();
        let roles: Vec<_> = users
            .iter()
            .map(|u| (&u.name[..], u.administrator))
            .collect();
        assert_eq!(roles, [("ana", true), ("bob", false)]);
    });
}

/// Only the administrator who was never found can be created again, and only after the
/// record that there are others.
#[test]
fn finishing_an_administrator_does_not_accept_other_changes() {
    use Action::{CreateUser, Grant, MakeAdministrator, SetPassword};
    let app = || b"app".to_vec();
    let cases = [
        vec![("ana", CreateUser)],
        vec![("zed", MakeAdministrator)],
        vec![("bob", MakeAdministrator)],
        vec![("ana", SetPassword), ("ana", MakeAdministrator)],
        vec![("ana", Grant(app(), BOTH)), ("ana", MakeAdministrator)],
        vec![("bob", CreateUser), ("ana", MakeAdministrator)],
        vec![
            ("ana", MakeAdministrator),
            ("ana", SetPassword),
            ("ana", CreateUser),
        ],
        vec![
            ("ana", MakeAdministrator),
            ("ana", CreateUser),
            ("bob", CreateUser),
            ("ana", CreateUser),
        ],
    ];
    for case in cases {
        new(|db| {
            before_permissions(db, "ana");
            before_permissions(db, "zed");
            forge(db, "ana", MakeAdministrator);
            forge(db, "zed", Grant(app(), BOTH));
            Permissions::load(db).unwrap();
            for (user, action) in case.clone() {
                forge(db, user, action);
            }
            let e = Permissions::load(db).err().expect("it was accepted");
            assert!(matches!(e, UserError::UnreadableAccess), "{case:?}");
        });
    }
}

/// Namespaces are removed while the administrator is missing, while the creation is
/// being finished, and after it. Each step can be interrupted.
#[test]
fn namespaces_are_removed_before_and_after_the_administrator_is_finished() {
    let disks = new(|db| {
        let mut permissions = Permissions::load(db).unwrap();
        permissions.set_administrator(db, "ana").unwrap();
        before_permissions(db, "zed");
        forge(db, "zed", Action::Grant(b"app".into(), BOTH));
        forge(db, "zed", Action::Grant(b"other".into(), BOTH));
    });
    // Reading the changes finishes a removal that was recorded. Otherwise, the old
    // namespace is still there. In both cases, a new one starts without access.
    let remove = |db: &Db<Disk>, name: &[u8]| {
        Permissions::load(db).unwrap();
        if db.namespace(name).unwrap().is_some() {
            remove_namespace(db, name).unwrap();
        }
        create_namespace(db, name).unwrap();
        assert_eq!(rights_of(db, "zed", name), NONE);
    };
    let is_missing = |result| matches!(result, Err(UserError::AdministratorMissing));

    let before = |db: &Db<Disk>| remove_namespace(db, b"app");
    each_cut(&disks, before, |crashed, done| {
        let db = crashed.open();
        assert!(!done || db.namespace(b"app").unwrap().is_none());
        remove(&db, b"app");
        assert_eq!(rights_of(&db, "zed", b"other"), BOTH);
        // It does not tell who exists, so the rest still waits for the administrator.
        assert!(is_missing(create_user(&db, "bob", "x")));
        assert!(is_missing(remove_user(&db, "zed")));
        assert!(is_missing(grant(&db, "zed", b"app", BOTH).map(drop)));
        create_user(&db, "ana", "x").unwrap();
        grant(&db, "zed", b"app", BOTH).unwrap();
        assert_eq!(list_users(&db).unwrap().len(), 2);
    });

    let db = disks.open();
    remove(&db, b"app");
    db.close().unwrap();
    let finish = |db: &Db<Disk>| create_user(db, "ana", "x");
    each_cut(&disks, finish, |crashed, _| {
        let db = crashed.open();
        // Also between the new record of the administrator and the end of the creation.
        remove(&db, b"app");
        if list_users(&db).unwrap().len() == 1 {
            create_user(&db, "ana", "x").unwrap();
        }
        assert_eq!(rights_of(&db, "zed", b"other"), BOTH);
    });

    let db = disks.open();
    create_user(&db, "ana", "x").unwrap();
    db.close().unwrap();
    let after = |db: &Db<Disk>| remove_namespace(db, b"other");
    each_cut(&disks, after, |crashed, done| {
        let db = crashed.open();
        assert!(!done || db.namespace(b"other").unwrap().is_none());
        remove(&db, b"other");
        grant(&db, "zed", b"other", READ_ONLY).unwrap();
        assert_eq!(rights_of(&db, "zed", b"other"), READ_ONLY);
        remove_user(&db, "zed").unwrap();
        create_user(&db, "bob", "x").unwrap();
        db.close().unwrap();
        let users = list_users(&crashed.open()).unwrap();
        let roles: Vec<_> = users
            .iter()
            .map(|u| (&u.name[..], u.administrator))
            .collect();
        assert_eq!(roles, [("ana", true), ("bob", false)]);
    });
}

/// Changes made while the server runs, with a failure at each write and sync, or with a
/// full disk. The connections already open never have more than what is stored, and a
/// change that worked is always seen.
#[test]
fn a_change_that_fails_never_leaves_an_open_connection_ahead() {
    type Run = fn(&Db<Disk>, &str) -> Result<(), UserError>;
    let changes: [(&str, Run); 4] = [
        ("grant", |db, user| {
            grant(db, user, b"other", BOTH).map(drop)
        }),
        ("revoke", |db, user| {
            revoke(db, user, b"app", BOTH).map(drop)
        }),
        ("password", |db, user| set_password(db, user, "new")),
        ("remove", |db, user| remove_user(db, user)),
    ];
    let rights = |access: &Access| {
        [&b"app"[..], b"other"].map(|name| Rights {
            read: access.allows(name, READ_ONLY),
            write: access.allows(name, WRITE_ONLY),
        })
    };
    let whole = with_bia();
    let (mut failed, mut full) = (0, 0);
    for (name, change) in changes {
        for kind in ["write", "sync", "space"] {
            for n in 0.. {
                let context = format!("{name}, {kind} {n}");
                let disks = whole.copy();
                let db = Arc::new(disks.open());
                let users = Users::load(&db).unwrap();
                let logins = Arc::new(Logins::new(users, &Settings::default()));
                let live = Live::new(Arc::clone(&db), Arc::clone(&logins));
                let session = logins.users.log_in("bia", "old").unwrap();
                let before = session.with_access(rights).unwrap();
                match kind {
                    "write" => disks.log.fail_write_after(n),
                    "sync" => disks.log.fail_sync_after(n),
                    _ => disks.data.set_free_space(Some(0)),
                }
                let done = live.change("bia", change).is_ok();
                let now = session.with_access(rights);
                let ends = matches!(name, "password" | "remove");
                match done {
                    true if ends => assert_eq!(now, None, "{context}"),
                    true => assert_ne!(now, Some(before), "{context}"),
                    false => failed += 1,
                }
                if let Some(now) = now {
                    let stored = Permissions::load(&db).unwrap().take("bia");
                    assert_eq!(now, rights(&stored), "{context}");
                    full += u32::from(!done);
                }
                let works = |password| logins.users.log_in("bia", password).is_some();
                assert!(!works("old") || !(done && ends), "{context}");
                assert_eq!(works("new"), done && name == "password", "{context}");
                if done || kind == "space" {
                    break;
                }
            }
        }
    }
    assert!(failed > 0 && full > 0, "{failed} {full}");
}

/// Namespaces that come and go, with failures, crashes and full disks all along, also
/// while an earlier removal is being finished. Each command happens entirely or not at
/// all, and never changes another namespace.
#[test]
fn random_namespaces_match_a_simple_model() {
    // Names that are close to each other.
    const NAMES: [&[u8]; 4] = [b"app", b"ap", b"app\0", b"other"];
    const USERS: [&str; 2] = ["ana", "bia"];
    /// What is stored in it, and what each user can do.
    type Model = BTreeMap<&'static [u8], (Option<u64>, [Rights; 2])>;
    let found = |db: &Db<Disk>| -> Model {
        let names = list_namespaces(db).unwrap().into_iter();
        let model = names.map(|stored| {
            let name = NAMES.into_iter().find(|name| *name == stored).unwrap();
            let value = db.namespace(name).unwrap().unwrap().get(b"key").unwrap();
            let value = value.map(|value| u64::from_le_bytes(value.try_into().unwrap()));
            (name, (value, USERS.map(|user| rights_of(db, user, name))))
        });
        model.collect()
    };
    let (mut cut, mut full, mut halves) = (0, 0, 0);
    for seed in 0..30 {
        let mut rng = Rng(seed);
        let mut disks = with_bia();
        let mut model = found(&disks.open());
        for step in 0..60_u64 {
            let name = NAMES[rng.below(4)];
            let user = rng.below(2);
            let rights = [READ_ONLY, WRITE_ONLY, BOTH][rng.below(3)];
            let context = format!("seed {seed}, step {step}, {name:?}");
            disks.log.heal();
            let is_full = rng.below(8) == 0;
            disks.data.set_free_space(is_full.then_some(0));
            let db = disks.open();
            if rng.coin() {
                match rng.coin() {
                    true => disks.log.fail_sync_after(rng.below(8)),
                    false => disks.log.fail_write_after(rng.below(8)),
                }
            }
            let mut next = model.clone();
            let exists = model.contains_key(name);
            let result = match rng.below(10) {
                0..3 => {
                    next.remove(name);
                    remove_namespace(&db, name)
                }
                // Without telling the server, which still knows the old access.
                3 => {
                    next.remove(name);
                    db.remove_namespace(name).map(drop).map_err(Into::into)
                }
                4 | 5 => {
                    next.entry(name).or_insert((None, [NONE; 2]));
                    create_namespace(&db, name)
                }
                6 => {
                    next.entry(name)
                        .and_modify(|had| had.1[user] = had.1[user].without(rights));
                    revoke(&db, USERS[user], name, rights).map(drop)
                }
                7 if exists => {
                    next.entry(name).and_modify(|had| had.0 = Some(step));
                    let space = db.namespace(name);
                    space
                        .and_then(|space| space.unwrap().put(b"key", &step.to_le_bytes()))
                        .map_err(Into::into)
                }
                _ => {
                    next.entry(name)
                        .and_modify(|had| had.1[user] = had.1[user].with(rights));
                    grant(&db, USERS[user], name, rights).map(drop)
                }
            };
            match result {
                Ok(()) => model = next.clone(),
                Err(UserError::NoSuchNamespace) => assert!(!exists, "{context}"),
                Err(UserError::Storage(Error::NamespaceExists)) => assert!(exists, "{context}"),
                Err(UserError::Storage(Error::DiskFull)) => full += 1,
                Err(UserError::Storage(_)) => cut += 1,
                Err(e) => panic!("{context}: {e}"),
            }
            // The power goes out for both at once, although they are copied in turns.
            for disk in [&disks.log, &disks.data] {
                disk.fail_write_after(0);
                disk.fail_sync_after(0);
            }
            let crashed = disks.crash(&mut rng);
            drop(db);
            disks = crashed;
            // The next command will finish the removal, and can be interrupted too.
            let is_half = {
                let db = disks.copy().open();
                let changes = db.namespace(CHANGES).unwrap().unwrap();
                let scan = changes
                    .range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX)
                    .unwrap();
                let last = scan.items.last().unwrap();
                last.1[1] == REMOVE_NAMESPACE
            };
            halves += u32::from(is_half);
            let looked = disks.copy();
            looked.log.heal();
            looked.data.set_free_space(None);
            let now = found(&looked.open());
            assert!(
                now == model || now == next,
                "{context}: {now:?}, not {next:?}"
            );
            model = now;
        }
    }
    // How many there are depends on the speed, so these are far below the usual.
    assert!(cut > 30 && full > 20 && halves > 5, "{cut} {full} {halves}");
}

/// Both removals were recorded, and the first of them did not end.
#[test]
fn one_opening_finishes_every_removal() {
    let disks = with_bia();
    let db = disks.open();
    forge(&db, "", Action::RemoveNamespace(b"app".into()));
    forge(&db, "", Action::RemoveNamespace(b"other".into()));
    let permissions = Permissions::load(&db).unwrap();
    assert!(permissions.removing.is_empty());
    assert!(list_namespaces(&db).unwrap().is_empty());
    for name in [b"app".to_vec(), b"other".to_vec()] {
        create_namespace(&db, &name).unwrap();
        assert_eq!(rights_of(&db, "bia", &name), NONE);
    }
}

#[test]
fn the_record_of_a_removal_has_no_user() {
    for action in [
        Action::RemoveNamespace(b"app".into()),
        Action::NamespaceRemoved(b"app".into()),
    ] {
        let mut removal = change(action);
        assert_eq!(Change::decode(5, &removal.encode(5)), None);
        removal.user.clear();
        assert!(Change::decode(5, &removal.encode(5)).is_some());
    }
}

/// Nobody can log in to this database, but it still works without login.
#[test]
fn damaged_changes_do_not_stop_a_creation() {
    let disks = with_bia();
    let db = disks.open();
    put(&db, 0, b"damaged");
    create_namespace(&db, b"new").unwrap();
    assert!(db.namespace(b"new").unwrap().is_some());
    let result = remove_namespace(&db, b"new");
    assert!(matches!(result, Err(UserError::UnreadableAccess)));
    assert!(db.namespace(b"new").unwrap().is_some());
}

#[test]
fn a_namespace_being_removed_cannot_get_a_quota() {
    let disks = with_bia();
    let db = disks.open();
    forge(&db, "", Action::RemoveNamespace(b"app".into()));
    let result = crate::set_quota(&db, b"app", Some(5));
    assert!(matches!(result, Err(UserError::NoSuchNamespace)));
    create_namespace(&db, b"app").unwrap();
    let all = crate::describe_namespaces(&db).unwrap();
    assert!(all.iter().all(|space| matches!(space.quota, Ok(None))));
}

/// Whatever stops the server from reading a user again, the user is out, and only this
/// one. The next change that works brings the user back.
#[test]
fn a_panic_while_reading_a_user_again_leaves_no_access() {
    let db = Arc::new(with_bia().open());
    let logins = Logins::new(Users::load(&db).unwrap(), &Settings::default());
    let logins = Arc::new(logins);
    let live = Live::new(db, Arc::clone(&logins));
    let session = logins.users.log_in("bia", "old").unwrap();
    let other = logins.users.log_in("ana", "x").unwrap();
    let result = live.change_and(
        "bia",
        |db, user| revoke(db, user, b"app", BOTH),
        |_, _| panic!("on purpose"),
    );
    assert!(matches!(result, Err(UserError::Unreadable)));
    assert!(session.with_access(|_| ()).is_none());
    assert!(logins.users.log_in("bia", "old").is_none());
    assert!(other.with_access(|_| ()).is_some());

    // The change itself was made, so this one has nothing to do.
    let again = live.change("bia", |db, user| revoke(db, user, b"app", BOTH));
    assert!(!again.unwrap());
    let access = logins.users.verify("bia", "old").unwrap();
    assert!(!access.allows(b"app", READ_ONLY) && access.allows(b"other", READ_ONLY));
}

/// Changes made while the server runs, one after the other, with a failure at any write
/// or sync, more changes after it, and then a crash. What an open connection can do, and
/// what is found when the server starts again, always come from the changes that worked,
/// with or without each one that failed.
#[test]
fn live_changes_agree_with_the_disk_after_a_crash() {
    /// The password, and the rights in `app` and `other`. `None` without the user. No
    /// password works if a change of it was recorded and did not end.
    type State = Option<(Option<String>, [Rights; 2])>;
    const SPACES: [&[u8]; 2] = [b"app", b"other"];
    let rights_in = |access: &Access| {
        SPACES.map(|name| Rights {
            read: access.allows(name, READ_ONLY),
            write: access.allows(name, WRITE_ONLY),
        })
    };
    let whole = with_bia();
    let (mut worked, mut failed, mut out, mut halves) = (0, 0, 0, 0);
    for seed in 0..40 {
        let mut rng = Rng(seed + 1);
        let disks = whole.copy();
        let db = Arc::new(disks.open());
        let users = Users::load(&db).unwrap();
        let logins = Arc::new(Logins::new(users, &Settings::default()));
        let live = Live::new(Arc::clone(&db), Arc::clone(&logins));
        let first = logins.users.log_in("ana", "x").unwrap();
        let mut session = logins.users.log_in("bia", "old");
        let mut possible: Vec<State> = vec![Some((Some("old".into()), [BOTH, READ_ONLY]))];
        match rng.below(5) {
            0 => {}
            1 | 2 => disks.log.fail_sync_after(rng.below(12)),
            _ => disks.log.fail_write_after(rng.below(12)),
        }
        for step in 0..6 {
            let context = format!("seed {seed}, step {step}");
            let space = rng.below(2);
            let rights = [READ_ONLY, WRITE_ONLY, BOTH][rng.below(3)];
            let kind = rng.below(12);
            let new = format!("password {step}");
            let result = live.change("bia", |db, user| match kind {
                0..5 => grant(db, user, SPACES[space], rights).map(drop),
                5..9 => revoke(db, user, SPACES[space], rights).map(drop),
                9 | 10 => set_password(db, user, &new),
                _ => remove_user(db, user),
            });
            let mut next = possible.clone();
            for state in &mut next {
                let Some((password, had)) = state else {
                    continue;
                };
                match kind {
                    0..5 => had[space] = had[space].with(rights),
                    5..9 => had[space] = had[space].without(rights),
                    9 | 10 => *password = Some(new.clone()),
                    _ => *state = None,
                }
            }
            match result {
                Ok(()) => {
                    worked += 1;
                    possible = next;
                    if kind >= 9 {
                        let now = session.take().and_then(|open| open.with_access(|_| ()));
                        assert_eq!(now, None, "{context}");
                    }
                }
                // There is only one possible state until something fails.
                Err(UserError::NoSuchUser) => assert!(possible.contains(&None), "{context}"),
                Err(UserError::Storage(_)) => {
                    failed += 1;
                    if let 9 | 10 = kind {
                        possible.extend(next.iter().flatten().map(|had| Some((None, had.1))));
                    }
                    possible.extend(next);
                }
                Err(e) => panic!("{context}: {e}"),
            }
            possible.sort_by_key(|state| format!("{state:?}"));
            possible.dedup();
            let is_open = |open: &Session| open.with_access(|_| ()).is_some();
            if !session.as_ref().is_some_and(is_open) {
                // Nobody gets in with a password that no state has.
                let mut passwords = possible
                    .iter()
                    .flatten()
                    .filter_map(|state| state.0.as_ref());
                session = passwords.find_map(|password| logins.users.log_in("bia", password));
                out += u32::from(session.is_none());
            }
            if let Some(now) = session
                .as_ref()
                .and_then(|open| open.with_access(rights_in))
            {
                let mut states = possible.iter().flatten();
                let is_possible = states.any(|state| state.1 == now);
                assert!(is_possible, "{context}: {now:?}, not {possible:?}");
            }
            assert!(first.with_access(|_| ()).is_some(), "{context}: the other");
        }
        // The power goes out for both at once, although they are copied in turns.
        for disk in [&disks.log, &disks.data] {
            disk.fail_write_after(0);
            disk.fail_sync_after(0);
        }
        let crashed = disks.crash(&mut rng);
        crashed.log.heal();
        crashed.data.heal();
        let db = crashed.open();
        let listed = list_users(&db).unwrap();
        let listed = listed.iter().find(|user| user.name == "bia");
        let users = Users::load(&db).unwrap();
        let found = possible.iter().any(|state| match state {
            None => listed.is_none(),
            Some((None, rights)) => listed.is_some_and(|user| {
                let found = SPACES.map(|name| user.access.get(name).copied().unwrap_or_default());
                !user.has_current_password && found == *rights
            }),
            Some((Some(password), rights)) => {
                let session = users.log_in("bia", password);
                session.and_then(|open| open.with_access(rights_in)) == Some(*rights)
            }
        });
        assert!(found, "seed {seed}: none of {possible:?}");
        halves += u32::from(listed.is_some_and(|user| !user.has_current_password));
        assert!(users.log_in("ana", "x").is_some());
    }
    // Far below the usual.
    assert!(
        worked > 10 && failed > 5 && out > 0 && halves > 0,
        "{worked} {failed} {out} {halves}"
    );
}

/// Many logins are being checked when the password changes or the user leaves. None of
/// them is still open once the change returned, whenever it began.
#[test]
fn a_login_being_checked_never_outlives_a_change() {
    let disks = with_bia();
    let db = Arc::new(disks.open());
    let users = Users::load(&db).unwrap();
    let logins = Arc::new(Logins::new(users, &Settings::default()));
    let live = Live::new(db, Arc::clone(&logins));
    let mut old = "old".to_owned();
    for round in 0..8 {
        let new = format!("password {round}");
        let (started, starts) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            let checking: Vec<_> = (0..4)
                .map(|_| {
                    let (started, users, old) = (started.clone(), &logins.users, &old);
                    scope.spawn(move || {
                        let mut sessions = Vec::new();
                        // The last ones begin after the change, or during it.
                        for _ in 0..4 {
                            started.send(()).unwrap();
                            sessions.extend(users.log_in("bia", old));
                        }
                        sessions
                    })
                })
                .collect();
            for _ in 0..=round {
                starts.recv().unwrap();
            }
            live.change("bia", |db, user| match round {
                7 => remove_user(db, user),
                _ => set_password(db, user, &new),
            })
            .unwrap();
            assert!(logins.users.log_in("bia", &old).is_none(), "{round}");
            for thread in checking {
                for session in thread.join().unwrap() {
                    assert_eq!(session.with_access(|_| ()), None, "{round}");
                }
            }
        });
        assert_eq!(logins.users.log_in("bia", &new).is_some(), round < 7);
        old = new;
    }
}

/// Two at the same time would take the same number for their records.
#[test]
fn live_changes_at_the_same_time_are_made_one_by_one() {
    let disks = with_bia();
    let db = Arc::new(disks.open());
    create_user(&db, "eve", "eve").unwrap();
    let before = list_changes(&db).unwrap().len();
    let users = Users::load(&db).unwrap();
    let logins = Arc::new(Logins::new(users, &Settings::default()));
    let live = Live::new(Arc::clone(&db), Arc::clone(&logins));
    const ROUNDS: usize = 40;
    let places = [("bia", b"app"), ("eve", b"app")];
    let sessions = [("bia", "old"), ("eve", "eve")]
        .map(|(user, password)| logins.users.log_in(user, password).unwrap());
    // Both start from the same rights.
    live.change("eve", |db, user| grant(db, user, b"app", BOTH))
        .unwrap();
    thread::scope(|scope| {
        for (user, space) in places {
            let live = &live;
            scope.spawn(move || {
                for _ in 0..ROUNDS {
                    let taken = live.change(user, |db, user| revoke(db, user, space, WRITE_ONLY));
                    assert!(taken.unwrap());
                    let given = live.change(user, |db, user| grant(db, user, space, WRITE_ONLY));
                    assert!(given.unwrap());
                }
            });
        }
    });
    assert_eq!(list_changes(&db).unwrap().len(), before + 1 + 4 * ROUNDS);
    for (session, (user, space)) in sessions.iter().zip(places) {
        assert_eq!(rights_of(&db, user, space), BOTH);
        let can = session.with_access(|access| access.allows(space, BOTH));
        assert_eq!(can, Some(true));
    }
}

/// The change is stored, and then either it panics or the user cannot be read again.
#[test]
fn a_live_change_that_ends_badly_is_still_applied() {
    let disks = with_bia();
    let db = Arc::new(disks.open());
    let users = Users::load(&db).unwrap();
    let logins = Arc::new(Logins::new(users, &Settings::default()));
    let live = Live::new(db, Arc::clone(&logins));
    let session = logins.users.log_in("bia", "old").unwrap();
    let reads = |session: &Session| session.with_access(|access| access.allows(b"app", READ_ONLY));
    assert_eq!(reads(&session), Some(true));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        live.change("bia", |db, user| -> Result<(), UserError> {
            revoke(db, user, b"app", BOTH)?;
            panic!("expected by this test")
        })
    }));
    assert!(panicked.is_err());
    assert_eq!(reads(&session), Some(false));

    // The panic does not stop the next ones.
    live.change("bia", |db, user| grant(db, user, b"app", BOTH))
        .unwrap();
    assert_eq!(reads(&session), Some(true));
    let other = logins.users.log_in("ana", "x").unwrap();
    let result = live.change("bia", |db, _| {
        put(db, 0, b"damaged");
        Ok(())
    });
    assert!(matches!(result, Err(UserError::UnreadableAccess)));
    assert_eq!(reads(&session), None);
    assert!(logins.users.log_in("bia", "old").is_none());
    // The other user stays, with the same access as before: none.
    assert_eq!(reads(&other), Some(false));
}

fn stored(db: &Db<Disk>, user: &str) -> Vec<u8> {
    let users = db.namespace(b"\0users").unwrap().unwrap();
    users.get(user.as_bytes()).unwrap().unwrap()
}

fn store(db: &Db<Disk>, user: &str, record: &[u8]) {
    let users = db.namespace(b"\0users").unwrap().unwrap();
    users.put(user.as_bytes(), record).unwrap();
}

/// Whether the old and the new password work, and what the listing says.
fn passwords(db: &Db<Disk>, user: &str) -> (bool, bool, bool) {
    let users = Users::load(db).unwrap();
    let listed = list_users(db).unwrap();
    let listed = listed.iter().find(|listed| listed.name == user).unwrap();
    let works = |password| users.verify(user, password).is_some();
    (works("old"), works("new"), listed.has_current_password)
}

/// For the administrator and for another user. The change can be cut again when it is
/// repeated, and the other user never notices.
#[test]
fn a_password_change_cut_anywhere_is_finished_by_repeating_it() {
    const OLD: (bool, bool, bool) = (true, false, true);
    const NEW: (bool, bool, bool) = (false, true, true);
    const OUT: (bool, bool, bool) = (false, false, false);
    for (user, other, is_old) in [
        ("ana", "bia", false),
        ("bia", "ana", false),
        ("ana", "bia", true),
        ("bia", "ana", true),
    ] {
        let disks = new(|db| {
            for name in ["ana", "bia"] {
                create_user(db, name, "old").unwrap();
                grant(db, name, b"app", READ_ONLY).unwrap();
            }
            if is_old {
                before_numbers(db);
            }
        });
        let change = |db: &Db<Disk>| set_password(db, user, "new");
        let check = |db: &Db<Disk>, before: u64, was: (bool, bool, bool), done: bool| {
            let found = passwords(db, user);
            assert_eq!(passwords(db, other), OLD);
            assert_eq!(rights_of(db, user, b"app"), READ_ONLY);
            match counts(db).0 - before {
                0 => assert!(!done && found == was, "{found:?}"),
                1 => assert!(found == NEW || (!done && found == OUT), "{found:?}"),
                n => panic!("{n} changes"),
            }
            found
        };
        let before = counts(&disks.copy().open()).0;
        let (mut half, mut again, mut only_numbered) = (0, 0, 0);
        each_cut(&disks, change, |crashed, done| {
            let db = crashed.open();
            let found = check(&db, before, OLD, done);
            if is_old {
                // Written before the change, or not at all.
                let is_recorded = counts(&db).0 > before;
                assert!(matches!(numbered(&db), Some(n) if n == before) || !is_recorded);
                only_numbered += u32::from(numbered(&db).is_some() && !is_recorded);
            }
            db.close().unwrap();
            if found != OUT {
                return;
            }
            half += 1;
            each_cut(&crashed, change, |crashed, done| {
                let db = crashed.open();
                if check(&db, before + 1, OUT, done) == OUT {
                    again += 1;
                    change(&db).unwrap();
                    assert_eq!(passwords(&db, user), NEW);
                }
            });
        });
        assert!(half > 0 && again > 0, "{user}: {half} {again}");
        assert_eq!(only_numbered > 0, is_old, "{user}");
    }
}

/// The first user, who is the administrator, another one, and the name of a removed one.
#[test]
fn a_user_whose_creation_was_cut_is_created_by_repeating_it() {
    let empty = new(|_| ());
    let one = new(|db| create_user(db, "ana", "old").unwrap());
    let removed = new(|db| {
        create_user(db, "ana", "old").unwrap();
        create_user(db, "bia", "old").unwrap();
        remove_user(db, "bia").unwrap();
    });
    let [old_one, old_removed] = [&one, &removed].map(|disks| {
        let disks = disks.copy();
        let db = disks.open();
        before_numbers(&db);
        db.close().unwrap();
        disks
    });
    for (disks, user) in [
        (empty, "ana"),
        (one, "bia"),
        (removed, "bia"),
        (old_one, "bia"),
        (old_removed, "bia"),
    ] {
        let create = |db: &Db<Disk>| create_user(db, user, "new");
        let has_recorded = |db: &Db<Disk>| {
            let last = list_changes(db).unwrap().pop();
            last.is_some_and(|last| last.user == user && last.action == Action::CreateUser)
        };
        let mut half = 0;
        each_cut(&disks, create, |crashed, done| {
            let db = crashed.open();
            if list_users(&db).unwrap().iter().all(|had| had.name != user) {
                assert!(!done);
                half += u32::from(has_recorded(&db));
                create(&db).unwrap();
            }
            assert_eq!(passwords(&db, user), (false, true, true));
            assert!(user == "ana" || passwords(&db, "ana") == (true, false, true));
            let users = list_users(&db).unwrap();
            assert!(
                users
                    .iter()
                    .all(|had| had.administrator == (had.name == "ana"))
            );
        });
        assert!(half > 0, "{user}");
    }
}

/// As when only the page with the users goes back, or the records are swapped.
#[test]
fn a_password_from_another_change_leaves_only_its_user_out() {
    let disks = new(|db| {
        create_user(db, "ana", "old").unwrap();
        create_user(db, "bia", "old").unwrap();
    });
    let db = disks.open();
    let (before, ana) = (stored(&db, "bia"), stored(&db, "ana"));
    set_password(&db, "bia", "new").unwrap();
    let after = stored(&db, "bia");
    let hash = str::from_utf8(&after[9..]).unwrap();
    // MakeAdministrator, two CreateUser, and SetPassword.
    assert_eq!(after, encode(3, hash));
    let others = [0, 1, 2, 4, u64::MAX].map(|number| encode(number, hash));
    for record in others.iter().chain([&before, &ana]) {
        store(&db, "bia", record);
        assert_eq!(passwords(&db, "bia"), (false, false, false));
        assert_eq!(passwords(&db, "ana"), (true, false, true));
        // Every other command still works for the user.
        assert!(grant(&db, "bia", b"app", BOTH).unwrap());
        assert!(revoke(&db, "bia", b"app", BOTH).unwrap());
        assert_eq!(passwords(&db, "bia"), (false, false, false));
    }
    store(&db, "bia", &after);
    assert_eq!(passwords(&db, "bia"), (false, true, true));
    store(&db, "bia", &before);
    set_password(&db, "bia", "new").unwrap();
    assert_eq!(passwords(&db, "bia"), (false, true, true));
    store(&db, "bia", &before);
    remove_user(&db, "bia").unwrap();
    assert_eq!(list_users(&db).unwrap().len(), 1);

    // Without any change that made a password, no number is right.
    new(|db| {
        before_permissions(db, "ana");
        Permissions::load(db).unwrap().number_passwords(db).unwrap();
        assert_eq!(passwords(db, "ana"), (false, false, true));
        for number in [0, 1, u64::MAX] {
            store(db, "ana", &encode(number, hash));
            assert_eq!(passwords(db, "ana"), (false, false, false));
        }
    });
}

/// It works as before until its password changes, and never again after that. Only a new
/// password writes from where there are numbers, and only once.
#[test]
fn a_record_without_a_number_works_until_the_password_changes() {
    let disks = new(|db| {
        create_user(db, "ana", "old").unwrap();
        create_user(db, "bia", "old").unwrap();
        before_numbers(db);
    });
    let db = disks.open();
    let old = [stored(&db, "ana"), stored(&db, "bia")];
    // None of these is about a password.
    assert_eq!(passwords(&db, "ana"), (true, false, true));
    grant(&db, "ana", b"app", BOTH).unwrap();
    list_changes(&db).unwrap();
    finish_removals(&db).unwrap();
    assert!(matches!(
        set_password(&db, "eva", "x"),
        Err(UserError::NoSuchUser)
    ));
    assert!(matches!(
        create_user(&db, "bia", "x"),
        Err(UserError::AlreadyExists)
    ));
    assert_eq!(numbered(&db), None);

    let next = counts(&db).0;
    set_password(&db, "ana", "new").unwrap();
    assert_eq!((stored(&db, "ana")[0], numbered(&db)), (2, Some(next)));
    assert_eq!(passwords(&db, "ana"), (false, true, true));
    assert_eq!(passwords(&db, "bia"), (true, false, true));
    store(&db, "ana", &old[0]);
    assert_eq!(passwords(&db, "ana"), (false, false, false));
    set_password(&db, "ana", "new").unwrap();
    assert_eq!(passwords(&db, "ana"), (false, true, true));

    // An older version records the change, and stores the password without a number.
    let mut permissions = Permissions::load(&db).unwrap();
    permissions.record(&db, "bia", Action::SetPassword).unwrap();
    store(&db, "bia", &old[1]);
    assert_eq!(passwords(&db, "bia"), (false, false, false));
    set_password(&db, "bia", "new").unwrap();
    assert_eq!(passwords(&db, "bia"), (false, true, true));
    create_user(&db, "eva", "new").unwrap();
    remove_user(&db, "eva").unwrap();
    assert_eq!(numbered(&db), Some(next));
}

/// A failure in the middle of a change made by a running server.
#[test]
fn a_password_change_that_fails_while_running_ends_only_that_user() {
    let old = with_bia();
    let db = old.open();
    before_numbers(&db);
    db.close().unwrap();
    for disks in [with_bia(), old] {
        for (user, password, other) in [("bia", "old", ("ana", "x")), ("ana", "x", ("bia", "old"))]
        {
            fail_while_running(&disks, user, password, other);
        }
    }
}

fn fail_while_running(disks: &Disks, user: &str, password: &str, other: (&str, &str)) {
    let mut half = 0;
    for n in 0.. {
        let disks = disks.copy();
        let db = Arc::new(disks.open());
        let logins = Logins::new(Users::load(&db).unwrap(), &Settings::default());
        let logins = Arc::new(logins);
        let live = Live::new(Arc::clone(&db), Arc::clone(&logins));
        let users = &logins.users;
        let (stays, changes) = (users.log_in(other.0, other.1), users.log_in(user, password));
        let is_open =
            |session: &Option<Session>| session.as_ref().unwrap().with_access(|_| ()).is_some();
        disks.log.fail_write_after(n);
        let result = live.change(user, |db, user| set_password(db, user, "new"));
        assert!(is_open(&stays) && users.verify(other.0, other.1).is_some());
        let works = [password, "new"].map(|password| users.verify(user, password).is_some());
        if result.is_ok() {
            assert!(works == [false, true] && !is_open(&changes));
            break;
        }
        // Either nothing was recorded, or the user is out.
        assert!(
            !works[1] && works[0] == is_open(&changes),
            "after {n} writes"
        );
        half += u32::from(!works[0]);
        // The next server finds the same, and repeating the command solves it.
        disks.log.fail_write_after(0);
        let crashed = disks.crash(&mut Rng(n as u64));
        drop((live, db));
        let db = crashed.open();
        let users = Users::load(&db).unwrap();
        assert!(users.verify(user, "new").is_none());
        assert!(users.verify(other.0, other.1).is_some());
        set_password(&db, user, "new").unwrap();
        let users = Users::load(&db).unwrap();
        assert!(users.verify(user, "new").is_some() && users.verify(user, password).is_none());
    }
    assert!(half > 0);
}

/// As when the disk fills up between the record of a new password and the password. The
/// database still works then, so the server can read the old one.
#[test]
fn a_half_done_password_change_ends_the_user_even_if_the_database_still_works() {
    let old = with_bia();
    let db = old.open();
    before_numbers(&db);
    db.close().unwrap();
    for disks in [with_bia(), old] {
        for (user, password, other) in [("bia", "old", ("ana", "x")), ("ana", "x", ("bia", "old"))]
        {
            let db = Arc::new(disks.copy().open());
            let logins = Logins::new(Users::load(&db).unwrap(), &Settings::default());
            let logins = Arc::new(logins);
            let live = Live::new(Arc::clone(&db), Arc::clone(&logins));
            let users = &logins.users;
            let open = users.log_in(user, password).unwrap();
            let stays = users.log_in(other.0, other.1).unwrap();
            let result = live.change(user, |db, user| {
                let mut permissions = Permissions::load(db)?;
                permissions.number_passwords(db)?;
                permissions.record(db, user, Action::SetPassword)?;
                Err::<(), _>(UserError::Storage(Error::DiskFull))
            });
            assert!(matches!(result, Err(UserError::Storage(Error::DiskFull))));
            assert!(open.with_access(|_| ()).is_none(), "{user}");
            assert!(users.verify(user, password).is_none(), "{user}");
            assert!(stays.with_access(|_| ()).is_some());
            assert!(users.verify(other.0, other.1).is_some());
            // Repeating it solves it, without starting the server again.
            live.change(user, |db, user| set_password(db, user, "new"))
                .unwrap();
            assert!(users.verify(user, "new").is_some());
            assert!(users.verify(user, password).is_none());
        }
    }
}
