use std::ops::Bound;

use noether_storage::{Error, Options};
use proptest::prelude::*;

use super::*;
use crate::users::{Users, create_user, set_password};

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
        Disks {
            data: self.data.snapshot(),
            log: self.log.snapshot(),
        }
    }

    fn crash(&self, rng: &mut Rng) -> Self {
        Disks {
            data: self.data.crash(rng),
            log: self.log.crash(rng),
        }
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
        kind in 0..3,
        rights in rights().prop_filter("something changes", |r| !r.is_empty()),
        by in proptest::option::of("[a-zç]{1,30}"),
        user in "[a-zç]{1,30}",
        name in proptest::collection::vec(any::<u8>(), 1..=MAX_NAME),
        seconds in 0..1_u64 << 39,
    ) {
        let action = match kind {
            _ if is_internal(&name) => Action::MakeAdministrator,
            0 => Action::Grant(name, rights),
            1 => Action::Revoke(name, rights),
            _ => Action::MakeAdministrator,
        };
        let when = UNIX_EPOCH + Duration::from_secs(seconds);
        let change = Change { when, by, user, action };
        prop_assert_eq!(Change::decode(&change.encode()), Some(change));
    }

    #[test]
    fn no_bytes_are_read_in_two_ways(record in proptest::collection::vec(0..5_u8, 0..40)) {
        if let Some(change) = Change::decode(&record) {
            prop_assert_eq!(change.encode(), record);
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
            permissions.apply(Change { user: user.to_string(), ..change(action) });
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
    let good = change(Action::Grant(b"app".into(), READ_ONLY)).encode();
    assert!(Change::decode(&good).is_some());
    let damage = |at: usize, byte| {
        let mut record = good.clone();
        record[at] = byte;
        record
    };
    let mut cases = vec![
        Vec::new(),
        damage(0, RECORD + 1),
        damage(1, 0),
        damage(1, 4),
        // Rights that do not exist, and none.
        damage(2, 4),
        damage(2, 0),
        // An administrator does not have a namespace.
        damage(1, MAKE_ADMINISTRATOR),
        // Lengths that go too far, and a user without a name.
        damage(11, 200),
        damage(12, 200),
        damage(12, 0),
        damage(13, b'\n'),
        damage(13, 0xff),
        // An internal namespace.
        damage(16, 0),
        [&good[..16], &[b'x'; MAX_NAME + 1]].concat(),
    ];
    cases.extend((0..=16).map(|len| good[..len].to_vec()));
    for record in cases {
        assert_eq!(Change::decode(&record), None, "{record:?}");
    }
}

#[test]
fn a_missing_or_strange_change_stops_everything() {
    type Damage = fn(&Db<Disk>);
    let damages: [Damage; 4] = [
        // The one that took the access away.
        |db| {
            let changes = db.namespace(CHANGES).unwrap().unwrap();
            changes.delete(&2_u64.to_be_bytes()).unwrap();
        },
        |db| {
            let changes = db.namespace(CHANGES).unwrap().unwrap();
            changes.delete(&0_u64.to_be_bytes()).unwrap();
        },
        |db| {
            let changes = db.namespace(CHANGES).unwrap().unwrap();
            changes.put(&2_u64.to_be_bytes(), b"").unwrap();
        },
        |db| {
            let changes = db.namespace(CHANGES).unwrap().unwrap();
            changes.put(b"x", b"x").unwrap();
        },
    ];
    for damage in damages {
        let disks = new(|db| {
            create_user(db, "ana", "x").unwrap();
            grant(db, "ana", b"app", BOTH).unwrap();
            revoke(db, "ana", b"app", BOTH).unwrap();
            grant(db, "ana", b"other", BOTH).unwrap();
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
    let actions = changes.into_iter().map(|change| change.action).collect();
    (listed, actions, users.verify("ana", "x").is_some())
}

/// Cuts a command at every write and sync, and loses part of what was not durable.
/// `allowed` tells which states can be found in the middle, besides the ones before
/// and after.
fn cut_everywhere(
    disks: &Disks,
    run: impl Fn(&Db<Disk>) -> Result<(), UserError>,
    allowed: impl Fn(&State) -> bool,
) {
    let before = state(disks);
    let whole = disks.copy();
    let db = whole.open();
    run(&db).unwrap();
    drop(db);
    let after = state(&whole);
    assert!(before != after);
    let mut rng = Rng(7);
    let mut failed = 0;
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
            let found = state(&crashed);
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
}

#[test]
fn a_crash_leaves_a_change_and_its_record_or_neither() {
    let disks = new(|db| create_user(db, "ana", "x").unwrap());
    let give = |db: &Db<Disk>| grant(db, "ana", b"app", BOTH).map(drop);
    cut_everywhere(&disks, give, |_| false);

    let db = disks.open();
    give(&db).unwrap();
    db.close().unwrap();
    let take = |db: &Db<Disk>| revoke(db, "ana", b"app", WRITE_ONLY).map(drop);
    cut_everywhere(&disks, take, |_| false);
    let replace = |db: &Db<Disk>| set_password(db, "ana", "y");
    cut_everywhere(&disks, replace, |_| false);
}

#[test]
fn a_crash_while_creating_a_user_never_loses_who_was_the_first() {
    // From before permissions: a user, and no record of any change.
    let old = new(|db| {
        create_user(db, "ana", "x").unwrap();
        let changes = db.namespace(CHANGES).unwrap().unwrap();
        changes.delete(&0_u64.to_be_bytes()).unwrap();
    });
    let (users, changes, password) = state(&old);
    assert!(users[0].administrator && users[0].access.is_empty());
    assert!(changes.is_empty() && password);
    let create = |db: &Db<Disk>| create_user(db, "bia", "z");
    let first_known = |(users, changes, password): &State| {
        users.len() == 1
            && users[0].administrator
            && changes[..] == [Action::MakeAdministrator]
            && *password
    };
    cut_everywhere(&old, create, first_known);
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
            Action::Grant(app(), READ_ONLY),
            Action::Grant(app(), WRITE_ONLY),
            Action::Revoke(app(), READ_ONLY),
        ]
    );
    // Many changes take more than one scan to read.
    let ana = || change(Action::Grant(app(), READ_ONLY));
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    for n in 4..2100_u64 {
        changes.put(&n.to_be_bytes(), &ana().encode()).unwrap();
    }
    assert_eq!(list_changes(&db).unwrap().len(), 2100);
    let last = changes.range_scan(Bound::Unbounded, Bound::Unbounded, 1, 1);
    assert!(last.unwrap().more);
}
