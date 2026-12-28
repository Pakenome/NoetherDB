//! `Debug` never shows names, keys, values or passwords, because it can end up in a log.

mod common;

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::fs;
use std::marker::PhantomData;
use std::ops::Bound;
use std::path::Path;

use common::*;
use noether_server::protocol::{ErrorCode, Refused, Request, Response};
use noether_server::{
    Action, InvalidSetting, NamespaceInfo, Rights, Server, Settings, UserChanges, UserError,
    create_namespace, create_user, describe_namespaces, grant, list_changes, list_users,
    remove_namespace, remove_user, revoke, set_password, set_quota,
};

/// In every name, key, value and password here.
const SECRET: &str = "zqx";

/// Neither as text nor as the numbers of the bytes, in one line or in many.
fn check(shown: &dyn Debug, expected: &str) {
    let (short, long) = (format!("{shown:?}"), format!("{shown:#?}"));
    assert!(short.contains(expected), "{short}");
    for text in [short, long] {
        let numbers: String = text.split_whitespace().collect();
        for secret in [SECRET, "122,113,120", "7a,71,78"] {
            assert!(!numbers.to_lowercase().contains(secret), "{text}");
        }
    }
}

struct Shown<T>(PhantomData<T>);

impl<T: Debug> Shown<T> {
    const HAS_DEBUG: bool = true;
}

/// Used only for a type without `Debug`.
trait NotShown {
    const HAS_DEBUG: bool = false;
}

impl<T> NotShown for Shown<T> {}

#[test]
fn stored_names_are_not_shown() {
    let folder = Folder::new();
    let db = folder.open();
    let (ana, bia) = ("zqx-ana", "zqx-bia");
    let (app, gone) = (&b"zqx-app"[..], &b"zqx-gone"[..]);
    for name in [app, gone] {
        create_namespace(&db, name).unwrap();
    }
    for user in [ana, bia] {
        create_user(&db, user, "zqx-password").unwrap();
        grant(&db, user, app, BOTH).unwrap();
    }
    let write = Rights {
        read: false,
        write: true,
    };
    revoke(&db, ana, app, write).unwrap();
    set_password(&db, ana, "zqx-other").unwrap();
    set_quota(&db, app, Some(9)).unwrap();
    check(&list_users(&db).unwrap(), "administrator: true, access: 1");
    let namespaces: Vec<NamespaceInfo> = describe_namespaces(&db).unwrap();
    assert_eq!(namespaces.len(), 2);
    check(&namespaces, "limit: 9");
    remove_user(&db, bia).unwrap();
    remove_namespace(&db, gone).unwrap();

    let changes = list_changes(&db).unwrap();
    check(&changes, "Change { when: ");
    // Every kind, by the name that it has.
    let kinds = changes.iter().map(|change| match &change.action {
        Action::Grant(..) => "Grant(7-byte name, Rights { read: true, write: true })",
        Action::Revoke(..) => "Revoke(7-byte name, Rights { read: false, write: true })",
        Action::MakeAdministrator => "MakeAdministrator",
        Action::CreateUser => "CreateUser",
        Action::SetPassword => "SetPassword",
        Action::RemoveUser => "RemoveUser",
        Action::RemoveNamespace(_) => "RemoveNamespace(8-byte name)",
        Action::NamespaceRemoved(_) => "NamespaceRemoved(8-byte name)",
        _ => panic!("a new kind"),
    });
    let mut found = BTreeSet::new();
    for (change, kind) in changes.iter().zip(kinds) {
        check(&change.action, kind);
        check(change, kind);
        // Who made it is a name too.
        let mut by_user = change.clone();
        by_user.by = Some(ana.into());
        check(&by_user, kind);
        found.insert(kind);
    }
    assert_eq!(found.len(), 8);

    // An error about one of them.
    let error = create_user(&db, ana, "zqx-password").unwrap_err();
    check(&error, "AlreadyExists");
    let error = grant(&db, ana, b"zqx-missing", BOTH).unwrap_err();
    check(&error, "NoSuchNamespace");
    db.close().unwrap();
}

#[test]
fn messages_do_not_show_what_they_have() {
    let (namespace, key, value) = (&b"zqx-app"[..], &b"zqx-key"[..], &b"zqx-value"[..]);
    let requests = [
        (login("zqx-ana", "zqx-password"), "Login"),
        (Request::Get { namespace, key }, "Get(7-byte key)"),
        (
            Request::Put {
                namespace,
                key,
                value,
            },
            "Put(7-byte key, 9-byte value)",
        ),
        (Request::Delete { namespace, key }, "Delete(7-byte key)"),
        (
            Request::Scan {
                namespace,
                start: Bound::Included(key),
                end: Bound::Excluded(value),
                limit: 5,
            },
            "Scan(up to 5 items)",
        ),
    ];
    for (request, expected) in requests {
        check(&request, expected);
    }
    check(&Response::Value(value), "Value(9 bytes)");
    let items = Response::Items {
        items: vec![(key, value)],
        more: true,
    };
    check(&items, "Items(1 items, more: true)");
}

/// A new public type has to be added here, and to the tests above if it can have a name
/// or anything else from a user.
#[test]
fn every_public_type_was_looked_at() {
    const {
        assert!(!Shown::<Server>::HAS_DEBUG && !Shown::<UserChanges>::HAS_DEBUG);
        // These have only numbers, flags, and texts from the program.
        assert!(Shown::<Rights>::HAS_DEBUG && Shown::<Settings>::HAS_DEBUG);
        assert!(Shown::<InvalidSetting>::HAS_DEBUG && Shown::<UserError>::HAS_DEBUG);
        assert!(Shown::<ErrorCode>::HAS_DEBUG && Shown::<Refused>::HAS_DEBUG);
    }
    let known = [
        "Action",
        "Change",
        "ErrorCode",
        "InvalidSetting",
        "NamespaceInfo",
        "Refused",
        "Request",
        "Response",
        "Rights",
        "Server",
        "Settings",
        "UserChanges",
        "UserError",
        "UserInfo",
    ];
    let mut found = BTreeSet::new();
    let server = Path::new(env!("CARGO_MANIFEST_DIR"));
    // The server shows the messages as its own.
    let sources = [server.join("src"), server.join("../noether-protocol/src")];
    for entry in sources
        .iter()
        .flat_map(|source| fs::read_dir(source).unwrap())
    {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        for line in fs::read_to_string(path).unwrap().lines() {
            let line = line.trim_start();
            let kinds = ["pub struct ", "pub enum ", "pub union ", "pub type "];
            if let Some(rest) = kinds.iter().find_map(|kind| line.strip_prefix(kind)) {
                let end = rest.find(|c: char| !c.is_alphanumeric()).unwrap();
                found.insert(rest[..end].to_owned());
            }
        }
    }
    assert!(found.iter().eq(known.iter()), "{found:?}");
}
