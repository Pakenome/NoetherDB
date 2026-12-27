//! Quotas set by the commands, and what a client sees at the limit.

mod common;

use std::path::Path;

use common::*;
use noether_server::protocol::{ErrorCode, Request, Response};
use noether_server::{
    Settings, UserError, create_namespace, create_user, describe_namespaces, grant, set_quota,
};

fn run(args: &[&str], dir: &Path) -> (bool, String) {
    let output = program(args, dir).output().unwrap();
    (output.status.success(), text(&output))
}

fn works(args: &[&str], dir: &Path) -> String {
    let (success, shown) = run(args, dir);
    assert!(success, "{args:?}: {shown}");
    shown
}

fn limit<'a>(name: &'a str, pages: &'a str) -> Vec<&'a str> {
    vec!["set-quota", "--namespace", name, "--pages", pages]
}

fn put<'a>(namespace: &'a [u8], key: &'a [u8], value: &'a [u8]) -> Request<'a> {
    Request::Put {
        namespace,
        key,
        value,
    }
}

/// `ana` can use `app` and `two`.
fn database() -> Folder {
    let folder = Folder::new();
    let db = folder.open();
    create_user(&db, USER, PASSWORD).unwrap();
    for name in [&b"app"[..], b"two"] {
        create_namespace(&db, name).unwrap();
        grant(&db, USER, name, BOTH).unwrap();
    }
    db.close().unwrap();
    folder
}

/// Limit and pages in use of `app`.
fn quota_of_app(folder: &Folder) -> Option<(u64, u64)> {
    let db = folder.open();
    let all = describe_namespaces(&db).unwrap();
    let app = all.into_iter().find(|space| space.name == b"app").unwrap();
    db.close().unwrap();
    app.quota.unwrap().map(|quota| (quota.limit, quota.used))
}

#[test]
fn a_client_is_told_that_the_quota_is_used_up() {
    let folder = database();
    let dir = &folder.0;
    assert!(works(&limit("app", "4"), dir).contains("quota set"));
    let server = serve(folder.open(), folder, Settings::default(), true);
    let mut client = server.connect();
    client.log_in();
    // Large values take pages of their own.
    let large = [7; 9000];
    client.ask(put(b"app", b"a", &large), Response::Done);
    let refused = error(ErrorCode::QuotaExceeded);
    for _ in 0..3 {
        client.ask(put(b"app", b"b", &large), refused.clone());
    }
    // It had no effect, the connection goes on, and everything else works.
    let [namespace, key] = [&b"app"[..], b"b"];
    client.ask(Request::Get { namespace, key }, Response::NotFound);
    client.ask(put(b"app", b"b", b"small"), Response::Done);
    client.ask(put(b"two", b"b", &large), Response::Done);
    client.ask(put(b"app", b"a", &large), Response::Done);
    let key = b"a";
    client.ask(Request::Get { namespace, key }, Response::Value(&large));
    client.ask(Request::Delete { namespace, key }, Response::Done);
    client.ask(put(b"app", b"c", &large), Response::Done);
    // Whoever cannot write there does not learn that there is a quota.
    client.ask(put(b"missing", b"b", &large), error(ErrorCode::NoAccess));
    drop(client);
    let folder = server.stop();
    assert_eq!(quota_of_app(&folder), Some((4, 4)));

    works(
        &["set-quota", "--namespace", "app", "--no-limit"],
        &folder.0,
    );
    let server = serve(folder.open(), folder, Settings::default(), true);
    let mut client = server.connect();
    client.log_in();
    client.ask(put(b"app", b"d", &large), Response::Done);
}

#[test]
fn quotas_are_listed_with_what_is_in_use() {
    let folder = database();
    let dir = &folder.0;
    let list = || {
        let output = program(&["list-namespaces"], dir).output().unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(list(), "\"app\"\n\"two\"\n");
    // It already has data when it gets the first limit.
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    app.put(b"a", &[7; 9000]).unwrap();
    drop(app);
    db.close().unwrap();
    works(&limit("app", "10"), dir);
    assert_eq!(list(), "\"app\": 4 of 10 pages of 4 KiB in use\n\"two\"\n");
    // Lower than what is in use, which removes nothing.
    works(&limit("app", "2"), dir);
    works(&limit("two", "1"), dir);
    let expected = "\"app\": 4 of 2 pages of 4 KiB in use\n\"two\": 1 of 1 pages of 4 KiB in use\n";
    assert_eq!(list(), expected);
    // Taking away what is not there is not a mistake.
    for _ in 0..2 {
        works(&["set-quota", "--namespace", "app", "--no-limit"], dir);
        assert_eq!(list(), "\"app\"\n\"two\": 1 of 1 pages of 4 KiB in use\n");
    }
    // Another namespace with the same name starts without one.
    works(
        &["remove-namespace", "--namespace", "two", "--confirm", "two"],
        dir,
    );
    works(&["create-namespace", "--namespace", "two"], dir);
    assert_eq!(list(), "\"app\"\n\"two\"\n");
}

#[test]
fn a_quota_is_only_for_a_namespace_that_exists() {
    let folder = database();
    let dir = &folder.0;
    for name in ["missing", "", "App"] {
        let (success, shown) = run(&limit(name, "5"), dir);
        assert!(!success && shown.contains("no namespace"), "{shown}");
    }
    let db = folder.open();
    // With a limit there, nobody could change users or access anymore.
    for name in [INTERNAL, b"\0access", b"\0missing"] {
        for pages in [Some(1), None] {
            let result = set_quota(&db, name, pages);
            assert!(matches!(result, Err(UserError::InternalNamespace)));
        }
    }
    let result = set_quota(&db, &[b'x'; 5000], Some(1));
    assert!(matches!(result, Err(UserError::NoSuchNamespace)));
    db.close().unwrap();
    let (mut child, _) = run_program(&["--port", "0"], dir).unwrap();
    let (success, shown) = run(&limit("app", "5"), dir);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!success && shown.contains("another program"), "{shown}");
    assert_eq!(quota_of_app(&folder), None);
}
